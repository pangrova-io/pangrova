package org.pangrova.coordinator.query.execution.split;

import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.PaimonSplitDetail;
import org.pangrova.protocol.v2.PhysicalFileScanDetail;

/** Byte-equivalent scan work estimated exclusively from already-bound planning metadata. */
public final class SplitPlacementWeight {
    // Keep the open cost independently of the payload size. Spark uses the same initial unit.
    private static final long FILE_OPEN_BYTES = 4L * 1024 * 1024;
    private static final long DECODE_BYTES_PER_ROW = 32L;
    private static final long MERGE_BYTES_PER_ROW = 64L;

    private SplitPlacementWeight() {}

    /** Estimates a restored split from its immutable physical range and typed read detail. */
    public static long forBoundSplit(DataSplit split) {
        return estimate(split, Math.max(0L, split.getLength()), 0L);
    }

    static long estimate(DataSplit data, long scanBytes, long estimatedRows) {
        if (!data.hasFileDetail()) {
            return Math.max(1L, scanBytes);
        }
        var detail = data.getFileDetail();
        if (detail.hasScanPartition()) {
            // The manifest partition exposes rows but does not expose its physical file count.
            return add(Math.max(FILE_OPEN_BYTES, scanBytes),
                    rowWork(detail.getScanPartition().getPhysicalRows(), DECODE_BYTES_PER_ROW));
        }
        if (detail.hasPaimon() && detail.getPaimon().getNeedsMerge()) {
            return mergeWork(scanBytes, detail.getPaimon());
        }
        if (ExactSourceReadContract.isPaimonMow(data)) {
            return mowWork(data, scanBytes);
        }
        long work = add(scanBytes, FILE_OPEN_BYTES);
        if (detail.hasPhysicalFileScan()) {
            return add(work, physicalFileWork(detail.getPhysicalFileScan(), DECODE_BYTES_PER_ROW));
        }
        work = add(work, rowWork(estimatedRows, DECODE_BYTES_PER_ROW));
        if (detail.hasIceberg()) {
            for (var delete : detail.getIceberg().getDeleteFilesList()) {
                // The connector estimate already includes the encoded delete bytes.
                work = add(work, add(FILE_OPEN_BYTES, rowWork(delete.getRecordCount(), DECODE_BYTES_PER_ROW)));
            }
        }
        return work;
    }

    private static long mowWork(DataSplit split, long scanBytes) {
        var scan = split.getFileDetail().getPhysicalFileScan();
        long bytes = Math.max(0L, split.getLength());
        long overhead = add(FILE_OPEN_BYTES, rowWork(scan.getPhysicalRows(), DECODE_BYTES_PER_ROW));
        if (scan.hasDeletionVector()) {
            var vector = scan.getDeletionVector();
            // A retained vector uses an independently opened member and bounded header/body ranges.
            // The live split includes those bytes; a restored split still knows the same range.
            bytes = add(bytes, add(Math.max(0L, vector.getByteLength()), 16));
            overhead = add(overhead, FILE_OPEN_BYTES);
            if (vector.hasCardinality()) {
                overhead = add(overhead, rowWork(vector.getCardinality(), DECODE_BYTES_PER_ROW));
            }
        }
        return add(Math.max(scanBytes, bytes), overhead);
    }

    private static long mergeWork(long scanBytes, PaimonSplitDetail paimon) {
        long physicalBytes = 0;
        long overhead = 0;
        for (var level : paimon.getLsmLevelsList()) {
            for (var file : level.getFilesList()) {
                // Restored merge splits retain each member size, not just the top primary range.
                physicalBytes = add(physicalBytes, Math.max(0L, file.getFileSize()));
                overhead = add(overhead, add(FILE_OPEN_BYTES, physicalFileWork(file.getScan(), MERGE_BYTES_PER_ROW)));
            }
        }
        // The live connector may already estimate the complete physical cohort; never count it twice.
        return Math.max(FILE_OPEN_BYTES, add(Math.max(scanBytes, physicalBytes), overhead));
    }

    private static long physicalFileWork(PhysicalFileScanDetail file, long bytesPerRow) {
        long work = file.getRowStart() >= 0 && file.getRowEnd() >= file.getRowStart()
                ? rowWork(file.getRowEnd() - file.getRowStart(), bytesPerRow) : 0L;
        if (file.hasDeletionVector()) {
            var deletion = file.getDeletionVector();
            work = add(work, add(FILE_OPEN_BYTES, Math.max(0L, deletion.getByteLength())));
            if (deletion.hasCardinality()) {
                work = add(work, rowWork(deletion.getCardinality(), DECODE_BYTES_PER_ROW));
            }
        }
        return work;
    }

    private static long rowWork(long rows, long bytesPerRow) {
        return Math.min(Long.MAX_VALUE / bytesPerRow, Math.max(0L, rows)) * bytesPerRow;
    }

    private static long add(long left, long right) {
        return left + Math.min(Long.MAX_VALUE - left, right);
    }
}
