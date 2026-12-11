package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.BaseFileScanTask;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.BaseDeleteLoader;
import org.apache.iceberg.data.GenericDeleteFilter;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.pangrova.connector.iceberg.read.IcebergPositionDeletes;

import java.util.List;
import java.util.function.Predicate;

/**
 * Ordinary SDK compaction delete membership. The official equality filter
 * materializes its key sets, so only bounded fixed-width key cohorts qualify.
 * Distributed plain-data stages do not use this selection.
 */
record IcebergCompactionDeleteSelection(PositionDeleteIndex positions, Predicate<Record> keep) {
    private static final long MAX_EQUALITY_RECORDS = 100_000;
    private static final long MAX_EQUALITY_KEY_BYTES = 64L * 1024 * 1024;
    private static final long MAX_EQUALITY_FILE_BYTES = 64L * 1024 * 1024;

    static IcebergCompactionDeleteSelection load(Table table, FileScanTask task) {
        var equality = task.deletes().stream()
                .filter(file -> file.content() == FileContent.EQUALITY_DELETES).toList();
        if (equality.isEmpty()) {
            return new IcebergCompactionDeleteSelection(IcebergPositionDeletes.load(table, task), row -> true);
        }
        Schema schema = table.schema();
        requireBoundedKeys(schema, equality);
        // Use the original SDK-selected task's exact attached equality files. No
        // position metadata is introduced into the equality filter's record schema.
        var selection = new BaseFileScanTask(task.file(), equality.toArray(DeleteFile[]::new),
                SchemaParser.toJson(schema), PartitionSpecParser.toJson(task.spec()),
                ResidualEvaluator.of(task.spec(), Expressions.alwaysTrue(), true));
        var filter = new GenericDeleteFilter(table.io(), selection, schema, schema);
        if (!filter.requiredSchema().sameSchema(schema)) {
            throw new UnsupportedOperationException("Iceberg equality compaction requires current fixed-width keys");
        }
        var positionFiles = task.deletes().stream()
                .filter(file -> file.content() == FileContent.POSITION_DELETES).toList();
        var positions = positionFiles.isEmpty() ? PositionDeleteIndex.empty()
                : new BaseDeleteLoader(table.io()::newInputFile)
                        .loadPositionDeletes(positionFiles, task.file().location());
        return new IcebergCompactionDeleteSelection(positions, filter.eqDeletedRowFilter());
    }

    /** Limits original metadata cardinality, raw fixed-width keys and encoded delete-file bytes. */
    static long requireBoundedKeys(Schema schema, List<DeleteFile> files) {
        long records = 0;
        long keyBytes = 0;
        long fileBytes = 0;
        for (var file : files) {
            if (file.recordCount() < 0 || file.fileSizeInBytes() < 0 || file.equalityFieldIds().isEmpty()) {
                throw new IllegalArgumentException("Iceberg equality delete lacks its SDK bounds");
            }
            records = Math.addExact(records, file.recordCount());
            fileBytes = Math.addExact(fileBytes, file.fileSizeInBytes());
            if (records > MAX_EQUALITY_RECORDS || fileBytes > MAX_EQUALITY_FILE_BYTES) throw unsupported();
            long width = 0;
            for (int id : file.equalityFieldIds()) {
                var field = schema.columns().stream().filter(column -> column.fieldId() == id)
                        .findFirst().orElseThrow(IcebergCompactionDeleteSelection::unsupported);
                width = Math.addExact(width, fixedWidth(field.type()));
            }
            keyBytes = Math.addExact(keyBytes, Math.multiplyExact(width, file.recordCount()));
            if (keyBytes > MAX_EQUALITY_KEY_BYTES) throw unsupported();
        }
        return keyBytes;
    }

    /**
     * Reserve the exact typed payload floor simultaneously owned by the official SDK delete loaders.
     * Iceberg materializes the equality file rows before merging their StructLikeSet and independently
     * constructs and merges position indexes. Count both typed representations and actual DV input
     * byte arrays. This is a checked reservation of known payload, not a measurement of JVM objects,
     * codec allocations, or a representation-specific upper bound on the entire Java heap.
     */
    static long reservedDeletePayload(Schema schema, List<DeleteFile> files) {
        var equality = files.stream().filter(file -> file.content() == FileContent.EQUALITY_DELETES).toList();
        long keyBytes = requireBoundedKeys(schema, equality);
        long bytes = Math.multiplyExact(2L, keyBytes);
        for (var file : files) {
            if (file.content() == FileContent.POSITION_DELETES) {
                // The official loader retains per-file and merged original position sets.
                long positions = Math.multiplyExact(2L * Long.BYTES, file.recordCount());
                bytes = Math.addExact(bytes, positions);
                if (file.contentSizeInBytes() != null) {
                    bytes = Math.addExact(bytes, file.contentSizeInBytes());
                }
            }
        }
        return bytes;
    }

    private static long fixedWidth(Type type) {
        return switch (type.typeId()) {
            case BOOLEAN -> 1;
            case INTEGER, FLOAT, DATE -> 4;
            case LONG, DOUBLE, TIME, TIMESTAMP, TIMESTAMP_NANO -> 8;
            case UUID, DECIMAL -> 16;
            case FIXED -> ((Types.FixedType) type).length();
            default -> throw unsupported();
        };
    }

    private static UnsupportedOperationException unsupported() {
        return new UnsupportedOperationException(
                "Iceberg ordinary equality compaction requires a bounded top-level fixed-width key cohort");
    }
}
