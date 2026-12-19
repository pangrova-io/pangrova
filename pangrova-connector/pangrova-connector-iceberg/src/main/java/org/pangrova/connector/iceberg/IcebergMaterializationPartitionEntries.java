package org.pangrova.connector.iceberg;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.types.Types;
import org.pangrova.connector.api.enums.MaterializationSourceFailureReason;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;

import static org.pangrova.connector.iceberg.IcebergMaterializationHistory.checkProofBudget;

/** Streams the official selected entries table without caching copies of all changed content files. */
final class IcebergMaterializationPartitionEntries {
    // The Iceberg manifest-entry status values from the official table format.
    private static final int EXISTING = 0;
    private static final int ADDED = 1;
    private static final int DELETED = 2;

    private final Table table;
    private final Table entries;
    private final PartitionSpec spec;
    private final SourceRef source;
    private final SplitPlanningBudget budget;

    IcebergMaterializationPartitionEntries(Table table, PartitionSpec spec, SourceRef source,
            SplitPlanningBudget budget) {
        this.table = table;
        this.entries = MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.ENTRIES);
        this.spec = spec;
        this.source = source;
        this.budget = budget;
    }

    /**
     * Visits the borrowed current-spec partition of each added or deleted data or delete-file entry.
     * The consumer must not retain the reusable partition data beyond the call.
     */
    void visit(Snapshot snapshot, Consumer<StructLike> visitor) {
        var pending = ownedManifests(snapshot);
        if (pending.isEmpty()) return;
        var scan = entries.newScan().useSnapshot(snapshot.snapshotId()).select("status", "data_file.partition");
        var projection = new Projection(scan.schema().asStruct(), spec.partitionType());
        try (var tasks = scan.planFiles()) {
            for (FileScanTask task : tasks) {
                checkProofBudget(budget);
                // The SDK plans its manifest list; only manifests owned by this exact
                // snapshot can contain the file changes counted by BaseSnapshot.
                var manifest = pending.remove(task.file().location());
                if (manifest == null) continue;
                visitManifest(task, manifest, projection, visitor);
            }
        } catch (IOException failure) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PROOF_INCOMPLETE,
                    "Could not complete Iceberg changed manifest proof", failure);
        }
        if (!pending.isEmpty()) {
            throw incomplete("Iceberg entries scan did not cover every original changed manifest");
        }
    }

    private Map<String, ManifestFile> ownedManifests(Snapshot snapshot) {
        Map<String, ManifestFile> owned = new HashMap<>();
        for (var manifest : snapshot.allManifests(table.io())) {
            checkProofBudget(budget);
            if (Long.valueOf(snapshot.snapshotId()).equals(manifest.snapshotId())) {
                owned.put(manifest.path(), manifest);
            }
        }
        return owned;
    }

    private void visitManifest(FileScanTask task, ManifestFile manifest, Projection projection,
            Consumer<StructLike> visitor) throws IOException {
        if (!task.isDataTask()) throw incomplete("Iceberg selected entries did not expose an SDK metadata task");
        try (var rows = task.asDataTask().rows()) {
            for (var row : rows) {
                checkProofBudget(budget);
                int status = row.get(projection.status(), Integer.class);
                if (status == EXISTING) continue;
                if (status != ADDED && status != DELETED) {
                    throw incomplete("Iceberg selected manifest has an unknown entry status");
                }
                if (manifest.partitionSpecId() != spec.specId()) {
                    throw new MaterializationSourceException(MaterializationSourceFailureReason.SHAPE_MISMATCH,
                            "Iceberg content file of " + source.canonicalName() + " uses partition spec "
                                    + manifest.partitionSpecId() + " instead of " + spec.specId());
                }
                visitor.accept(projection.partition(row));
            }
        }
    }

    private static MaterializationSourceException incomplete(String message) {
        return new MaterializationSourceException(MaterializationSourceFailureReason.PROOF_INCOMPLETE, message);
    }

    /** Metadata table partition structs may union fields from older specs. Map by SDK field IDs, not ordinal names. */
    private static final class Projection {
        private final int status;
        private final int file;
        private final int partition;
        private final int[] ordinals;
        private final Types.StructType expected;
        private final PartitionData current;

        Projection(Types.StructType root, Types.StructType expected) {
            this.status = position(root, root.field("status").fieldId());
            var fileField = root.field("data_file");
            this.file = position(root, fileField.fieldId());
            var fileType = fileField.type().asStructType();
            var partitionField = fileType.field("partition");
            this.partition = position(fileType, partitionField.fieldId());
            var actual = partitionField.type().asStructType();
            this.expected = expected;
            this.current = new PartitionData(expected);
            this.ordinals = expected.fields().stream().mapToInt(field -> position(actual, field.fieldId())).toArray();
        }

        int status() { return status; }

        StructLike partition(StructLike row) {
            var values = row.get(file, StructLike.class).get(partition, StructLike.class);
            for (int index = 0; index < ordinals.length; index++) {
                var type = expected.fields().get(index).type().typeId().javaClass();
                current.set(index, values.get(ordinals[index], type));
            }
            return current;
        }

        private static int position(Types.StructType type, int fieldId) {
            for (int index = 0; index < type.fields().size(); index++) {
                if (type.fields().get(index).fieldId() == fieldId) return index;
            }
            throw incomplete("Iceberg selected metadata projection is missing an original field");
        }
    }
}
