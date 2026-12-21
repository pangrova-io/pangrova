package org.pangrova.connector.iceberg.index;

import org.pangrova.connector.api.index.statistics.DataFileStatistics;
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
import java.util.List;
import java.util.Map;

/** Per-file index statistics from one selected Iceberg scan task, never from table-wide NDV. */
public final class IcebergFileStatistics {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergFileStatistics.class);
    private static final long UNKNOWN_ROW_COUNT = -1L;
    private static final long UNKNOWN_NULL_COUNT = -1L;
    private static final long UNKNOWN_COLUMN_SIZE = -1L;
    private static final long UNKNOWN_FILE_NDV = -1L;

    private IcebergFileStatistics() {}

    /**
     * Builds the observed file and column statistics for a task of the selected snapshot.
     * Bounds conservatively cover surviving values. Counts include delete effects only when proven.
     * Snapshot-level Puffin statistics do not describe this individual file.
     *
     * @param table owning SDK table, used to read file-scoped deletion vectors
     * @param task task obtained by planning the selected snapshot
     * @param schema schema used to interpret the selected task's bounds
     * @param snapshotId snapshot that produced the task
     * @return file observation; absent evidence is not reported as zero
     */
    public static DataFileStatistics read(Table table, FileScanTask task, Schema schema, long snapshotId) {
        DataFile file = task.file();
        long rows = liveRowCount(table, task);
        return new DataFileStatistics(file.location(), Long.toString(snapshotId), rows, file.fileSizeInBytes(),
                extractColumnStatistics(file, schema, rows));
    }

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
    private static long liveRowCount(Table table, FileScanTask task) {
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

    private static List<FileColumnStatistics> extractColumnStatistics(
            DataFile dataFile, Schema schema, long liveRowCount) {
        Map<Integer, ByteBuffer> lowerBounds = dataFile.lowerBounds();
        Map<Integer, ByteBuffer> upperBounds = dataFile.upperBounds();
        Map<Integer, Long> nullCounts = dataFile.nullValueCounts();
        Map<Integer, Long> sizes = dataFile.columnSizes();
        List<FileColumnStatistics> stats = new ArrayList<>();

        for (Types.NestedField field : schema.columns()) {
            var column = buildColumnStatistics(field, lowerBounds, upperBounds, nullCounts,
                    dataFile.recordCount(), liveRowCount, sizes == null ? null : sizes.get(field.fieldId()));
            if (column.minValue() != null || column.maxValue() != null
                    || column.nullCount() >= 0) {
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
            long physicalRowCount, long liveRowCount, Long columnSize) {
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
        return new FileColumnStatistics(
                field.name(), minVal, maxVal, nullCount,
                liveRowCount, UNKNOWN_FILE_NDV,
                columnSize == null || columnSize < 0 ? UNKNOWN_COLUMN_SIZE : columnSize);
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
}
