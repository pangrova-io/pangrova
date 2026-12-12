package org.pangrova.connector.paimon.statistics;

import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.stats.ColStats;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.RowType;
import org.pangrova.connector.paimon.read.PaimonRowExtractor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Builds {@link TableStatistics} for a Paimon table from snapshot summary
 * and optional table-level column statistics.
 */
public final class PaimonTableStatisticsReader {
    private static final Logger LOG = LoggerFactory.getLogger(PaimonTableStatisticsReader.class);

    private PaimonTableStatisticsReader() {}

    /** Builds table statistics for the given Paimon table. */
    public static TableStatistics build(FileStoreTable table, Snapshot snapshot, RowType schema) {
        if (snapshot == null) return new TableStatistics(0, 0, 0, Map.of());
        var columnStats = new LinkedHashMap<String, TableStatistics.ColumnStatistics>();
        var originalStats = originalStats(table, snapshot);
        for (var field : schema.getFields()) {
            var original = originalStats.get(field.id());
            if (original == null || !original.type().equals(field.type())) {
                columnStats.put(field.name(), TableStatistics.ColumnStatistics.UNKNOWN);
            } else {
                var statistic = original.value();
                columnStats.put(field.name(), new TableStatistics.ColumnStatistics(
                        statistic.nullCount().orElse(-1L), statistic.distinctCount().orElse(-1L),
                        neutralBound(field.type(), statistic.min().orElse(null)),
                        neutralBound(field.type(), statistic.max().orElse(null)),
                        statistic.avgLen().isPresent() ? statistic.avgLen().getAsLong() : -1.0));
            }
        }
        // The SDK summary has no total byte-size field. A physical record-count
        // estimate (including merge records) is not an exact COUNT result.
        Long rowCount = snapshot.totalRecordCount();
        return new TableStatistics(rowCount == null ? -1 : rowCount, -1, -1, columnStats);
    }

    /**
     * Official ANALYZE deserializes SDK internal values (BinaryString, Decimal,
     * Timestamp). Do not expose connector-owned classes to the planner's SPI.
     * Use the same exact scalar conversion as the SDK column reader.
     */
    private static Comparable<?> neutralBound(DataType type, Comparable<?> sdkValue) {
        if (sdkValue == null) return null;
        try {
            Object value = PaimonRowExtractor.getValue(GenericRow.of(sdkValue), 0, type);
            return value instanceof Comparable<?> comparable ? comparable : null;
        } catch (RuntimeException unavailable) {
            // Bounds are optional; an unqualified type must not discard valid counts.
            LOG.debug("event=paimon_statistics_bound_unavailable type={}", type, unavailable);
            return null;
        }
    }

    private record TypedStatistics(DataType type, ColStats<?> value) {}

    /**
     * The SDK deserializes ANALYZE values using Statistics.schemaId, not the current table schema.
     * Its map keys therefore still name the collected fields. Project by stable field ID before
     * associating a value with the selected reader's name; a renamed/reused name is not identity.
     */
    private static Map<Integer, TypedStatistics> originalStats(FileStoreTable table, Snapshot snapshot) {
        try {
            var statistics = table.store().newStatsFileHandler().readStats(snapshot).orElse(null);
            if (statistics == null || statistics.colStats() == null) return Map.of();
            // Paimon inherits the stats file across data commits. Only an ANALYZE
            // immediately following its sampled snapshot proves that the rows are still the same.
            boolean analyzedParent = snapshot.commitKind() == Snapshot.CommitKind.ANALYZE
                    && statistics.snapshotId() == snapshot.id() - 1;
            if (statistics.snapshotId() != snapshot.id() && !analyzedParent) {
                return Map.of();
            }
            var source = statistics.schemaId() == table.schema().id()
                    ? table.schema() : table.schemaManager().schema(statistics.schemaId());
            var result = new LinkedHashMap<Integer, TypedStatistics>();
            for (var field : source.fields()) {
                var value = statistics.colStats().get(field.name());
                if (value != null) {
                    result.put(field.id(), new TypedStatistics(field.type(), value));
                }
            }
            return result;
        } catch (RuntimeException unavailable) {
            // Optional statistics must not prevent an otherwise valid snapshot from being read.
            LOG.debug("event=paimon_table_statistics_unavailable snapshot={}", snapshot.id(), unavailable);
            return Map.of();
        }
    }
}
