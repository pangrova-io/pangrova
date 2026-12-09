package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.function.LongPredicate;
import java.util.function.ObjLongConsumer;

/**
 * Exact row accounting shared by the local SDK rewrite and independently
 * issued plain-file stages. Physical source rows, surviving streamed rows and
 * finalized SDK file records are separate measurements. No publication or
 * physical receipt authority belongs to this row transfer.
 */
final class IcebergCompactionRows {
    private static final int CHECK_ROWS = 4_096;

    private IcebergCompactionRows() {}

    record Transfer(long physicalRows, long survivingRows) {}

    /** Stream one already selected whole file and the caller's exact delete mask. */
    static Transfer transfer(Table table, FileScanTask task, LongPredicate deletedPositions,
            IcebergRollingDataFiles output, Runnable checkpoint) {
        if (task.file().format() != FileFormat.PARQUET || task.start() != 0
                || task.length() != task.file().fileSizeInBytes() || task.file().recordCount() < 0) {
            throw new IllegalArgumentException("Iceberg row transfer requires its original whole Parquet file");
        }
        long[] surviving = {0};
        long physical = scan(table, table.schema(), task, deletedPositions, (row, position) -> {
            output.write(row);
            surviving[0] = Math.incrementExact(surviving[0]);
        }, true, checkpoint);
        if (physical != task.file().recordCount()) {
            throw new IllegalStateException("Iceberg compaction scan differs from original row count");
        }
        return new Transfer(physical, surviving[0]);
    }

    /** The finalized physical file descriptors must account for every streamed survivor. */
    static void requireFinalizedRows(List<DataFile> files, long surviving) {
        long rows = 0;
        for (var file : files) rows = Math.addExact(rows, file.recordCount());
        if (rows != surviving) {
            throw new IllegalStateException("Iceberg compaction output differs from surviving input row count");
        }
    }

    static long scan(Table table, Schema schema, FileScanTask task, LongPredicate deletedPositions,
            ObjLongConsumer<Record> consumer, boolean exact, Runnable checkpoint) {
        checkpoint.run();
        try (CloseableIterable<Record> reader = Parquet
                .read(table.io().newInputFile(task.file().path().toString()))
                .project(schema)
                .createReaderFunc(fs -> GenericParquetReaders.buildReader(schema, fs))
                .split(task.start(), task.length())
                .build()) {
            long position = task.start();
            for (Record row : reader) {
                // Check every physical row block, including those containing
                // no survivors. Sparse or fully deleted inputs still yield.
                if ((position & (CHECK_ROWS - 1)) == 0) checkpoint.run();
                if (exact && position >= task.file().recordCount()) {
                    throw new IllegalStateException("Logical scan exceeded exact physical file row count");
                }
                if (!deletedPositions.test(position)) {
                    consumer.accept(row, position);
                }
                position = Math.incrementExact(position);
            }
            checkpoint.run();
            return position - task.start();
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to read data file: " + task.file().path(), failure);
        }
    }
}
