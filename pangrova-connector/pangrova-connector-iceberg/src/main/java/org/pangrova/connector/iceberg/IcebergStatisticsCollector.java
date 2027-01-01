package org.pangrova.connector.iceberg;

import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Collects column-level statistics from Iceberg manifest files and Puffin statistics files.
 * Reads NDV from Puffin Theta Sketch blobs when available (Iceberg 1.5+).
 */
final class IcebergStatisticsCollector {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergStatisticsCollector.class);

    private IcebergStatisticsCollector() {}

    /**
     * Builds table statistics from an Iceberg snapshot summary and manifest files.
     */
    static TableStatistics buildStatistics(Snapshot snapshot, Table icebergTable, IcebergTableHandle handle) {
        return snapshotStatistics(snapshot, handle, 0, () -> collectColumnStatistics(snapshot, icebergTable));
    }

    /** Binds query statistics using the selected metadata already loaded by the catalog. */
    static TableStatistics planningStatistics(
            Snapshot snapshot, Table table, IcebergTableHandle handle, Schema selectedSchema) {
        return snapshotStatistics(snapshot, handle, handle.targetScanRangeBytes(), () -> {
            var ndv = IcebergPuffinStatistics.read(table, snapshot, false);
            Map<String, TableStatistics.ColumnStatistics> columns = new HashMap<>();
            for (Types.NestedField field : selectedSchema.columns()) {
                Long distinct = ndv.get(field.fieldId());
                columns.put(field.name(), distinct == null ? TableStatistics.ColumnStatistics.UNKNOWN
                        : new TableStatistics.ColumnStatistics(-1, distinct, null, null, -1.0));
            }
            return columns;
        });
    }

    private static TableStatistics snapshotStatistics(Snapshot snapshot, IcebergTableHandle handle,
            long targetRangeBytes, Supplier<Map<String, TableStatistics.ColumnStatistics>> columns) {
        // A range scan reads only files appended between its endpoints. The end
        // snapshot's live-file, row and byte totals describe a different source.
        if (IcebergTableHandle.READ_MODE_INCREMENTAL.equals(handle.readMode())) {
            return TableStatistics.UNKNOWN;
        }
        var summary = snapshot.summary();
        long rowCount = optionalCount(summary, SnapshotSummary.TOTAL_RECORDS_PROP);
        long dataSize = optionalCount(summary, SnapshotSummary.TOTAL_FILE_SIZE_PROP);
        long sourceWorkUnits = optionalCount(summary, SnapshotSummary.TOTAL_DATA_FILES_PROP);
        // The snapshot has file counts and total bytes. Actual ranges are chosen from
        // manifest offsets during enumeration, so this only sizes the candidate stage.
        if (sourceWorkUnits > 0 && targetRangeBytes > 0 && dataSize > 0) {
            sourceWorkUnits = Math.max(sourceWorkUnits, dataSize / targetRangeBytes);
        }
        return new TableStatistics(rowCount, dataSize, sourceWorkUnits, columns.get());
    }

    /**
     * Costing estimates from one selected snapshot's immutable metadata only.
     * Without its reconciled manifest inventory, source work units and column metrics remain unknown.
     */
    static TableStatistics summaryEstimates(Snapshot snapshot) {
        var summary = snapshot.summary();
        return new TableStatistics(optionalCount(summary, SnapshotSummary.TOTAL_RECORDS_PROP),
                optionalCount(summary, SnapshotSummary.TOTAL_FILE_SIZE_PROP));
    }

    /** Optional summary metrics are estimates; one unavailable metric does not hide the others. */
    private static long optionalCount(Map<String, String> summary, String key) {
        if (summary == null) return -1;
        String value = summary.get(key);
        if (value == null) return -1;
        try {
            long count = Long.parseLong(value);
            return count >= 0 ? count : -1;
        } catch (NumberFormatException unavailable) {
            LOG.debug("event=iceberg_snapshot_summary_count_unavailable property={}", key);
            return -1;
        }
    }

    /**
     * Aggregates null counts, lower/upper bounds from all data files in manifests,
     * then builds per-column statistics.
     */
    static Map<String, TableStatistics.ColumnStatistics> collectColumnStatistics(
            Snapshot snapshot, Table icebergTable) {
        Schema schema = snapshot.schemaId() == null ? icebergTable.schema()
                : icebergTable.schemas().get(snapshot.schemaId());
        if (schema == null) throw new IllegalStateException("Selected statistics schema is unavailable");
        Map<String, TableStatistics.ColumnStatistics> colStats = new HashMap<>();
        for (Types.NestedField field : schema.columns()) {
            colStats.put(field.name(), TableStatistics.ColumnStatistics.UNKNOWN);
        }
        try {
            AggregatedManifestStats agg = aggregateFromManifests(snapshot, icebergTable, schema);
            Map<Integer, Long> puffinNdv = IcebergPuffinStatistics.read(icebergTable, snapshot, true);
            buildColumnStatistics(schema, agg, colStats, puffinNdv);
        } catch (Exception e) {
            LOG.debug("event=column_stats_collection_failed table={} error={}",
                    icebergTable.name(), e.getMessage());
        }
        return colStats;
    }

    /**
     * Scans all manifest files and aggregates null counts, bounds, file size, and file count.
     */
    private static AggregatedManifestStats aggregateFromManifests(
            Snapshot snapshot, Table icebergTable, Schema schema) throws Exception {
        Map<Integer, FieldMetrics> fields = new HashMap<>();
        long nonEmptyFiles = 0;

        var specs = icebergTable.specs();
        for (org.apache.iceberg.ManifestFile manifest : snapshot.dataManifests(icebergTable.io())) {
            IcebergManifestCompatibility.requireManifest(specs, manifest);
            try (org.apache.iceberg.ManifestReader<org.apache.iceberg.DataFile> reader =
                         org.apache.iceberg.ManifestFiles.read(manifest, icebergTable.io(), specs)) {
                for (org.apache.iceberg.DataFile dataFile : reader) {
                    if (dataFile.recordCount() == 0) continue;
                    nonEmptyFiles++;
                    aggregateNullCounts(fields, dataFile);
                    mergeBoundsMap(fields, dataFile.lowerBounds(), schema, true);
                    mergeBoundsMap(fields, dataFile.upperBounds(), schema, false);
                }
            }
        }
        return new AggregatedManifestStats(fields, nonEmptyFiles);
    }

    /**
     * Converts aggregated manifest stats into per-column ColumnStatistics.
     * Reads NDV from Puffin statistics files when available.
     */
    private static void buildColumnStatistics(
            Schema schema, AggregatedManifestStats agg,
            Map<String, TableStatistics.ColumnStatistics> colStats,
            Map<Integer, Long> puffinNdv) {
        for (Types.NestedField field : schema.columns()) {
            int fieldId = field.fieldId();
            var metrics = agg.fields().get(fieldId);
            long nullCount = metrics != null && metrics.nullFiles == agg.nonEmptyFiles()
                    ? metrics.nullCount : -1L;
            Comparable<?> min = metrics != null && metrics.lowerFiles == agg.nonEmptyFiles()
                    ? neutralBound(metrics.lower) : null;
            Comparable<?> max = metrics != null && metrics.upperFiles == agg.nonEmptyFiles()
                    ? neutralBound(metrics.upper) : null;
            long ndv = puffinNdv.getOrDefault(fieldId, -1L);
            // File bytes divided by file/column count are not per-row value bytes.
            // The SDK metadata does not prove an uncompressed average value size.
            double avgSize = -1.0;
            colStats.put(field.name(),
                    new TableStatistics.ColumnStatistics(nullCount, ndv, min, max, avgSize));
        }
    }

    private static void aggregateNullCounts(Map<Integer, FieldMetrics> fields,
                                            org.apache.iceberg.DataFile file) {
        var counts = file.nullValueCounts();
        if (counts == null) return;
        for (var entry : counts.entrySet()) {
            long count = entry.getValue();
            if (count < 0) continue;
            var metrics = fields.computeIfAbsent(entry.getKey(), ignored -> new FieldMetrics());
            metrics.nullCount = Math.addExact(metrics.nullCount, count);
            metrics.nullFiles++;
            // A measured all-null field has no value bounds. That is complete
            // evidence, unlike an ordinary file that omitted column metrics.
            if (count == file.recordCount()) {
                if (file.lowerBounds() == null || !file.lowerBounds().containsKey(entry.getKey())) {
                    metrics.lowerFiles++;
                }
                if (file.upperBounds() == null || !file.upperBounds().containsKey(entry.getKey())) {
                    metrics.upperFiles++;
                }
            }
        }
    }

    private static void mergeBoundsMap(Map<Integer, FieldMetrics> fields,
            Map<Integer, ByteBuffer> raw, Schema schema, boolean keepSmaller) {
        if (raw == null) return;
        for (var entry : raw.entrySet()) {
            Types.NestedField field = schema.findField(entry.getKey());
            if (field == null || !field.type().isPrimitiveType()) continue;
            try {
                Object value = Conversions.fromByteBuffer(field.type(), entry.getValue());
                if (value == null) continue;
                var comparator = Comparators.<Object>forType(field.type().asPrimitiveType());
                var metrics = fields.computeIfAbsent(entry.getKey(), ignored -> new FieldMetrics());
                if (keepSmaller) {
                    if (metrics.lower == null || comparator.compare(value, metrics.lower) < 0) {
                        metrics.lower = value;
                    }
                    metrics.lowerFiles++;
                } else {
                    if (metrics.upper == null || comparator.compare(value, metrics.upper) > 0) {
                        metrics.upper = value;
                    }
                    metrics.upperFiles++;
                }
            } catch (RuntimeException unavailable) {
                // An unavailable typed bound contributes no coverage. Other files
                // must not turn a partial bound into a complete table bound.
            }
        }
    }

    private static Comparable<?> neutralBound(Object value) {
        if (value instanceof CharSequence text) return text.toString();
        if (value instanceof ByteBuffer bytes) {
            var copy = ByteBuffer.allocate(bytes.remaining());
            copy.put(bytes.duplicate()).flip();
            return copy.asReadOnlyBuffer();
        }
        // Do not return format-owned SDK classes through the neutral statistics SPI.
        return value instanceof Comparable<?> comparable && value.getClass().getClassLoader() == null
                ? comparable : null;
    }

    private static final class FieldMetrics {
        private long nullCount;
        private long nullFiles;
        private Object lower;
        private long lowerFiles;
        private Object upper;
        private long upperFiles;
    }

    /**
     * Per-field evidence coverage across the complete selected manifest inventory,
     * without visiting every schema field for every data file.
     */
    private record AggregatedManifestStats(Map<Integer, FieldMetrics> fields, long nonEmptyFiles) {}
}
