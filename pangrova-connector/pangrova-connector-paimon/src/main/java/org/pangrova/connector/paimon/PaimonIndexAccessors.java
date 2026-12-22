package org.pangrova.connector.paimon;

import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.connector.paimon.scan.PaimonDataFileExtractor;
import org.pangrova.connector.paimon.index.PaimonSnapshotAwareMetadata;
import org.pangrova.connector.paimon.type.PaimonTypeMapper;
import org.pangrova.connector.api.index.statistics.DataFileStatistics;
import org.pangrova.connector.api.index.statistics.FileColumnStatistics;
import org.pangrova.connector.api.index.NativeIndexCapability;
import org.pangrova.connector.api.enums.NativeIndexType;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.stats.SimpleStatsEvolutions;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Index-related metadata accessors for the Paimon connector: data-file
 * listing, file-level statistics, and snapshot-aware metadata.
 */
final class PaimonIndexAccessors {

    private static final Logger LOG = LoggerFactory.getLogger(PaimonIndexAccessors.class);

    private PaimonIndexAccessors() {}

    /**
     * Paimon provides MIN_MAX for all columns (manifest + data file statistics)
     * and BLOOM_FILTER, BITMAP, BSI conditionally based on table properties.
     */
    static List<NativeIndexCapability> nativeIndexCapabilities() {
        return List.of(
                new NativeIndexCapability(
                        NativeIndexType.MIN_MAX,
                        List.of("*"),
                        "Paimon manifest statistics + data file min/max"),
                new NativeIndexCapability(
                        NativeIndexType.BLOOM_FILTER,
                        List.of(),
                        "Paimon file-index bloom filters for configured columns"),
                new NativeIndexCapability(
                        NativeIndexType.BITMAP,
                        List.of(),
                        "Paimon file-index bitmap for configured columns"),
                new NativeIndexCapability(
                        NativeIndexType.BSI,
                        List.of(),
                        "Paimon file-index BSI for configured numeric columns")
        );
    }

    /** Lists the physical data-file paths from one immutable current snapshot. */
    static List<String> listDataFiles(Catalog catalog, String schemaName, String tableName) {
        try {
            Identifier tableId = PaimonTableIdentity.physicalIdentifier(catalog, schemaName, tableName);
            Table table = PaimonTableIdentity.loadFresh(catalog, tableId);
            PaimonSnapshotAwareMetadata snapshotMetadata =
                    new PaimonSnapshotAwareMetadata(table);
            return snapshotMetadata.currentSnapshotFiles()
                    .map(snapshot -> snapshot.files().stream().map(SnapshotDataFile::path).toList())
                    .orElseGet(List::of);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to list complete Paimon data files for "
                            + schemaName + "." + tableName, e);
        }
    }

    /** Returns snapshot-aware metadata for the table, or empty on failure. */
    static Optional<SnapshotAwareMetadata> getSnapshotAwareMetadata(
            Catalog catalog, String schemaName, String tableName) {
        try {
            Table table = PaimonTableIdentity.loadPhysical(catalog, schemaName, tableName);
            return table instanceof FileStoreTable
                    ? Optional.of(new PaimonSnapshotAwareMetadata(table))
                    : Optional.empty();
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to resolve Paimon snapshot metadata for "
                            + schemaName + "." + tableName, e);
        }
    }

    /** Reads file-level statistics for the requested data file paths. */
    static List<DataFileStatistics> getFileStatistics(
            Catalog catalog, String schemaName, String tableName, List<String> dataFilePaths) {
        return getFileStatistics(catalog, schemaName, tableName, null, dataFilePaths);
    }

    /** Reads statistics from the requested retained snapshot, never substituting the table head. */
    static List<DataFileStatistics> getFileStatistics(
            Catalog catalog, String schemaName, String tableName, String snapshotId, List<String> dataFilePaths) {
        try {
            Identifier tableId = PaimonTableIdentity.physicalIdentifier(catalog, schemaName, tableName);
            Table table = PaimonTableIdentity.loadFresh(catalog, tableId);
            if (!(table instanceof FileStoreTable fileStore)) {
                return List.of();
            }
            FileStoreTable selected = snapshotId == null
                    ? fileStore : PaimonSnapshotAwareMetadata.retainedSnapshotView(fileStore, snapshotId);
            Set<String> targetPaths = new HashSet<>(dataFilePaths);
            var projection = new ColumnStatsProjection(selected);

            List<DataFileStatistics> result = new ArrayList<>();
            for (Split split : selected.newReadBuilder().newScan().plan().splits()) {
                if (!(split instanceof DataSplit dataSplit)) {
                    if (snapshotId != null) {
                        throw new IllegalStateException("Cannot prove the snapshot for a non-data Paimon split");
                    }
                    continue;
                }
                if (snapshotId != null && !snapshotId.equals(Long.toString(dataSplit.snapshotId()))) {
                    throw new IllegalStateException("Paimon statistics split differs from the selected snapshot");
                }
                collectMatchingFileStats(dataSplit, projection, targetPaths, result);
            }
            return result;
        } catch (Exception e) {
            LOG.warn("action=get_file_statistics_failed schema={} table={} error={}",
                    schemaName, tableName, e.getMessage());
            return List.of();
        }
    }

    private static void collectMatchingFileStats(DataSplit dataSplit, ColumnStatsProjection projection,
                                                 Set<String> targetPaths, List<DataFileStatistics> result) {
        for (DataFileMeta fileMeta : dataSplit.dataFiles()) {
            String filePath = PaimonDataFileExtractor.buildFilePath(dataSplit, fileMeta);
            if (!targetPaths.contains(filePath)) {
                continue;
            }
            List<FileColumnStatistics> colStats = projection.read(fileMeta);
            result.add(new DataFileStatistics(
                    filePath, String.valueOf(dataSplit.snapshotId()),
                    fileMeta.rowCount(), fileMeta.fileSize(), colStats));
        }
    }

    private record StatsSchema(List<DataField> fields, Map<Integer, DataType> types) {
        static StatsSchema from(List<DataField> fields) {
            var types = new HashMap<Integer, DataType>();
            fields.forEach(field -> types.put(field.id(), field.type()));
            return new StatsSchema(List.copyOf(fields), Map.copyOf(types));
        }
    }

    /**
     * Paimon can store only selected columns in dense manifest statistics. Reuse the official
     * schema/field projection, and publish bounds only for the same physical field ID and type.
     */
    private static final class ColumnStatsProjection {
        private final FileStoreTable table;
        private final List<DataField> current;
        private final Map<Long, StatsSchema> schemas = new HashMap<>();
        private final SimpleStatsEvolutions evolutions;

        private ColumnStatsProjection(FileStoreTable table) {
            this.table = table;
            this.current = table.rowType().getFields();
            schemas.put(table.schema().id(), StatsSchema.from(current));
            this.evolutions = new SimpleStatsEvolutions(id -> schema(id).fields(), table.schema().id());
        }

        private StatsSchema schema(long id) {
            return schemas.computeIfAbsent(id,
                    version -> StatsSchema.from(table.schemaManager().schema(version).fields()));
        }

        private List<FileColumnStatistics> read(DataFileMeta file) {
            var raw = file.valueStats();
            if (raw == null || file.writeCols() != null || raw.minValues() == null || raw.maxValues() == null) {
                // Partial-column files need a separate logical data-evolution interpretation.
                return List.of();
            }
            try {
                var source = schema(file.schemaId());
                var projection = evolutions.getOrCreate(file.schemaId());
                var dense = file.valueStatsCols();
                var min = projection.evolution(raw.minValues(), dense);
                var max = projection.evolution(raw.maxValues(), dense);
                var counts = raw.nullCounts() == null ? null
                        : projection.evolution(raw.nullCounts(), file.rowCount(), dense);
                return readFields(file, source, min, max, counts);
            } catch (RuntimeException failure) {
                // An unavailable historical schema or projection cannot turn into manufactured stats.
                LOG.debug("action=file_stats_skip file={} error={}", file.fileName(), failure.getMessage());
                return List.of();
            }
        }

        private List<FileColumnStatistics> readFields(DataFileMeta file, StatsSchema source,
                InternalRow min, InternalRow max, InternalArray nullCounts) {
            var result = new ArrayList<FileColumnStatistics>();
            for (int i = 0; i < current.size(); i++) {
                var field = current.get(i);
                // The SDK may cast evolved statistics for a restricted query predicate. The generic
                // comparison SPI cannot assume such a cast is ordered for every possible predicate.
                if (!field.type().equals(source.types().get(field.id()))) continue;
                try {
                    var stats = buildFieldStats(file, field, min, max, nullCounts, i);
                    if (stats != null) result.add(stats);
                } catch (RuntimeException failure) {
                    LOG.debug("action=column_stats_skip column={} type={} error={}",
                            field.name(), field.type(), failure.getMessage());
                }
            }
            return result;
        }
    }

    private static FileColumnStatistics buildFieldStats(
            DataFileMeta file, DataField field, InternalRow minValues,
            InternalRow maxValues, InternalArray nullCounts, int index) {
        Comparable<?> min = PaimonTypeMapper.extractComparable(minValues, index, field.type());
        Comparable<?> max = PaimonTypeMapper.extractComparable(maxValues, index, field.type());
        long nullCount = resolveNullCount(nullCounts, index, file.rowCount());
        if (min == null && max == null && nullCount < 0) return null;
        // NDV and column byte size are not present in Paimon's SimpleStats.
        return new FileColumnStatistics(field.name(), min, max, nullCount, file.rowCount(), -1L, -1L);
    }

    private static long resolveNullCount(InternalArray counts, int index, long rows) {
        if (counts == null || index >= counts.size() || counts.isNullAt(index)) return -1L;
        long value = counts.getLong(index);
        return value >= 0 && value <= rows ? value : -1L;
    }
}
