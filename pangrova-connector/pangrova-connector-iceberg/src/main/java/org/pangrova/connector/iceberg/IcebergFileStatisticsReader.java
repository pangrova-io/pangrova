package org.pangrova.connector.iceberg;

import org.pangrova.connector.api.index.statistics.FileColumnStatistics;
import org.pangrova.connector.iceberg.read.IcebergPositionDeletes;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Builds per-file column statistics for L0 partition pruning, sourcing values
 * from the connector's native (Iceberg) metadata rather than a JDBC sidecar.
 *
 * <ul>
 *   <li>Min/max bounds come from the physical manifest and conservatively cover surviving rows.
 *       A live null count is reported only when {@link DataFile#nullValueCounts()} and the
 *       live row count prove it; missing or ambiguous null counts must not prove a complete match.</li>
 *   <li>NDV is read from the table's Puffin {@link org.apache.iceberg.StatisticsFile}
 *       (Apache DataSketches Theta v1) when present — the Iceberg-standard format
 *       written by Spark/Trino {@code ANALYZE}. See {@link IcebergStatisticsCollector}
 *       for the table-level reader; this class scopes the same map per snapshot
 *       and looks up by Iceberg field ID.</li>
 *   <li>Live row count is {@code dataFile.recordCount()} minus the number of unique
 *       positions covered by the data file's delete files (positional deletes or
 *       v3 deletion-vector Puffin blobs). This makes cardinalities returned to L0
 *       pruning consistent with what {@code IcebergPageSourceProvider} actually
 *       emits for the file at scan time, addressing G-INDEX-07's deletion-vector
 *       awareness gap. When the live count cannot be proven — equality deletes,
 *       or a delete file that cannot be read — it is reported as
 *       {@link #UNKNOWN_ROW_COUNT} instead of an over-count.</li>
 * </ul>
 *
 * <p>This reader replaces the connector-side data path of the legacy JDBC stats
 * sidecar ({@code JdbcIndexStatisticsStore}). The JDBC store remains as a cache
 * over Puffin (it is populated from connector results); plans-of-record are now
 * Puffin and live manifests.</p>
 */
final class IcebergFileStatisticsReader {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergFileStatisticsReader.class);

    private IcebergFileStatisticsReader() {}

    /**
     * Builds {@link FileColumnStatistics} for one Iceberg {@link FileScanTask},
     * applying deletion-vector awareness to the live row count and Puffin NDV
     * per column when available.
     *
     * @param table       Iceberg SDK table reference (used for Puffin / DV I/O)
     * @param task        scan task whose data file we report stats for
     * @param schema      table schema (for column ordering and bound decoding)
     * @param puffinNdv   field-ID → NDV from the snapshot's Puffin stats files;
     *                    pass an empty map if no Puffin stats are present
     * @return available column evidence, possibly empty if the file has no
     *         manifest or supplied NDV evidence
     */
    static List<FileColumnStatistics> buildFileColumnStatistics(
            Table table, FileScanTask task, Schema schema, Map<Integer, Long> puffinNdv) {
        DataFile dataFile = task.file();
        long liveRowCount = liveRowCount(table, task);
        return extractColumnStatistics(dataFile, schema, puffinNdv, liveRowCount);
    }

    /**
     * Sentinel for a live row count that cannot be derived (equality deletes or
     * unreadable delete files). Consumers must treat it as "unknown", never as
     * a small row count.
     */
    static final long UNKNOWN_ROW_COUNT = -1L;
    private static final long UNKNOWN_NULL_COUNT = -1L;

    /**
     * Returns {@code dataFile.recordCount()} minus the count of unique deleted
     * positions covered by all delete files attached to {@code task}.
     *
     * <p>Returns {@link #UNKNOWN_ROW_COUNT} when the live count cannot be
     * proven: equality deletes reference key values rather than positions, and
     * a delete-read failure means the position set is incomplete. Returning the
     * raw record count in those cases would over-report live rows and mislead
     * pruning.</p>
     */
    static long liveRowCount(Table table, FileScanTask task) {
        long total = task.file().recordCount();
        List<DeleteFile> deletes = task.deletes();
        if (deletes == null || deletes.isEmpty()) {
            return total;
        }
        if (hasEqualityDelete(deletes)) {
            LOG.debug("event=live_row_count_unknown reason=equality_delete file={}",
                    task.file().path());
            return UNKNOWN_ROW_COUNT;
        }
        try {
            long live = total - IcebergPositionDeletes.load(table, task).cardinality();
            return Math.max(live, 0L);
        } catch (RuntimeException e) {
            LOG.debug("event=live_row_count_unknown reason=delete_read_failed file={} error={}",
                    task.file().path(), e.getMessage());
            return UNKNOWN_ROW_COUNT;
        }
    }

    private static boolean hasEqualityDelete(List<DeleteFile> deletes) {
        for (DeleteFile deleteFile : deletes) {
            if (deleteFile.content() == FileContent.EQUALITY_DELETES) {
                return true;
            }
        }
        return false;
    }

    static List<FileColumnStatistics> extractColumnStatistics(
            DataFile dataFile, Schema schema,
            Map<Integer, Long> puffinNdv, long liveRowCount) {
        Map<Integer, ByteBuffer> lowerBounds = dataFile.lowerBounds();
        Map<Integer, ByteBuffer> upperBounds = dataFile.upperBounds();
        Map<Integer, Long> nullCounts = dataFile.nullValueCounts();
        List<FileColumnStatistics> stats = new ArrayList<>();

        for (Types.NestedField field : schema.columns()) {
            var column = buildColumnStatistics(field, lowerBounds, upperBounds, nullCounts, puffinNdv,
                    dataFile.recordCount(), liveRowCount);
            if (column.minValue() != null || column.maxValue() != null
                    || column.nullCount() >= 0 || column.approximateNdv() >= 0) {
                stats.add(column);
            }
        }
        return stats;
    }

    private static FileColumnStatistics buildColumnStatistics(
            Types.NestedField field,
            Map<Integer, ByteBuffer> lowerBounds,
            Map<Integer, ByteBuffer> upperBounds,
            Map<Integer, Long> nullCounts,
            Map<Integer, Long> puffinNdv,
            long physicalRowCount, long liveRowCount) {
        int fieldId = field.fieldId();
        Comparable<?> minVal = null;
        Comparable<?> maxVal = null;
        if (lowerBounds != null && upperBounds != null) {
            ByteBuffer lowerBuf = lowerBounds.get(fieldId);
            ByteBuffer upperBuf = upperBounds.get(fieldId);
            if (lowerBuf != null && upperBuf != null) {
                minVal = convertBound(field.type(), lowerBuf);
                maxVal = convertBound(field.type(), upperBuf);
            }
        }
        long nullCount = resolveNullCount(nullCounts, fieldId, physicalRowCount, liveRowCount);
        long ndv = capNdv(puffinNdv, fieldId, liveRowCount);
        return new FileColumnStatistics(
                field.name(), minVal, maxVal, nullCount,
                liveRowCount, ndv, 0L);
    }

    private static long resolveNullCount(Map<Integer, Long> nullCounts, int fieldId,
            long physicalRowCount, long liveRowCount) {
        if (liveRowCount == 0) {
            return 0L;
        }
        Long physical = nullCounts == null ? null : nullCounts.get(fieldId);
        if (physical == null || physical < 0 || physical > physicalRowCount) {
            return UNKNOWN_NULL_COUNT;
        }
        if (physical == 0 || liveRowCount == physicalRowCount) {
            return physical;
        }
        if (physical == physicalRowCount && liveRowCount >= 0) {
            return liveRowCount;
        }
        // Deleting some rows from a mixed-null file does not reveal which values were deleted.
        return UNKNOWN_NULL_COUNT;
    }

    private static long capNdv(Map<Integer, Long> puffinNdv, int fieldId, long liveRowCount) {
        long ndv = puffinNdv == null ? -1L : puffinNdv.getOrDefault(fieldId, -1L);
        if (ndv > liveRowCount && liveRowCount >= 0) {
            ndv = liveRowCount;
        }
        return ndv;
    }

    private static Comparable<?> convertBound(Type type, ByteBuffer buffer) {
        try {
            Object value = org.apache.iceberg.types.Conversions.fromByteBuffer(type, buffer.duplicate());
            if (value instanceof CharSequence text) {
                return text.toString();
            }
            return value instanceof Comparable<?> bound ? bound : null;
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * Convenience: returns an empty NDV map. Callers that don't yet have a
     * snapshot pinned can use this until {@link IcebergStatisticsCollector#readNdvFromPuffin}
     * is invoked.
     */
    static Map<Integer, Long> emptyPuffinNdv() {
        return new HashMap<>();
    }
}
