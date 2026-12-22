package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IdentityPartitionConverters;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.util.PartitionUtil;
import org.pangrova.connector.iceberg.read.IcebergDataFileReader;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.LongPredicate;
import java.util.function.ObjLongConsumer;
import java.util.function.Predicate;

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
        return transferTo(table, task, deletedPositions, row -> true, output::write, checkpoint);
    }

    /**
     * Reads the ordinary SDK-selected position/DV union and qualified equality-key membership.
     * A row deleted by both contributes one logical removal, while physical position coverage
     * is still measured independently.
     */
    static Transfer readExactDeleteEffect(Table table, FileScanTask task, Consumer<Record> survivor,
            Runnable checkpoint) {
        checkpoint.run();
        var selection = IcebergCompactionDeleteSelection.load(table, task);
        var index = selection.positions();
        long expectedPositions = index.isEmpty() ? 0 : index.cardinality();
        long[] observedPositions = {0};
        long[] equalityOnly = {0};
        var result = transferTo(table, task, position -> {
            boolean deleted = index.isDeleted(position);
            if (deleted) observedPositions[0]++;
            return deleted;
        }, row -> {
            boolean keep = selection.keep().test(row);
            if (!keep) equalityOnly[0]++;
            return keep;
        }, survivor, checkpoint);
        if (observedPositions[0] != expectedPositions
                || result.physicalRows() - result.survivingRows()
                        != Math.addExact(expectedPositions, equalityOnly[0])) {
            throw new IllegalStateException("Iceberg compaction rows differ from the SDK position-delete coverage");
        }
        return result;
    }

    private static Transfer transferTo(Table table, FileScanTask task, LongPredicate deletedPositions,
            Predicate<Record> keep, Consumer<Record> survivor, Runnable checkpoint) {
        long surviving = 0;
        try (var input = openWholeFile(table, table.schema(), task, checkpoint)) {
            Record row;
            while ((row = input.next()) != null) {
                // Positions are the original physical ordinals, including deleted rows.
                if (!deletedPositions.test(input.physicalRows() - 1) && keep.test(row)) {
                    survivor.accept(row);
                    surviving = Math.incrementExact(surviving);
                }
            }
            return new Transfer(input.physicalRows(), surviving);
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to read data file: " + task.file().path(), failure);
        }
    }

    /** The same exact SDK whole-file owner serves synchronous transfer and bounded batch consumers. */
    static WholeFileInput openWholeFile(Table table, Schema schema, FileScanTask task, Runnable checkpoint) {
        if (!IcebergDataFileReader.supports(task.file().format()) || task.start() != 0
                || task.length() != task.file().fileSizeInBytes() || task.file().recordCount() < 0) {
            throw new IllegalArgumentException("Iceberg row transfer requires an original whole supported data file");
        }
        checkpoint.run();
        return new WholeFileInput(openTask(table, schema, task), task.file().recordCount(), checkpoint);
    }

    /** One scoped pull reader; no whole-group row materialization inside the source. */
    static final class WholeFileInput implements AutoCloseable {
        private final CloseableIterable<Record> reader;
        private final long expectedRows;
        private final Runnable checkpoint;
        private CloseableIterator<Record> iterator;
        private long physicalRows;
        private boolean exhausted;
        private boolean closed;

        private WholeFileInput(CloseableIterable<Record> reader, long expectedRows, Runnable checkpoint) {
            this.reader = reader;
            this.expectedRows = expectedRows;
            this.checkpoint = checkpoint;
        }

        Record next() {
            if (closed) throw new IllegalStateException("Iceberg whole-file input is closed");
            if (exhausted) return null;
            if (iterator == null) iterator = reader.iterator();
            if (!iterator.hasNext()) {
                checkpoint.run();
                if (physicalRows != expectedRows) {
                    throw new IllegalStateException("Iceberg compaction scan differs from original row count");
                }
                exhausted = true;
                return null;
            }
            // The checkpoint cadence measures physical rows, not survivors.
            if ((physicalRows & (CHECK_ROWS - 1)) == 0) checkpoint.run();
            if (physicalRows >= expectedRows) {
                throw new IllegalStateException("Logical scan exceeded exact physical file row count");
            }
            var row = Objects.requireNonNull(iterator.next(), "Iceberg SDK row");
            physicalRows = Math.incrementExact(physicalRows);
            return row;
        }

        long physicalRows() {
            return physicalRows;
        }

        @Override public void close() throws IOException {
            if (!closed) {
                reader.close();
                closed = true;
            }
        }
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
        // Existing CDC/logical Parquet callers retain their current format boundary.
        if (task.file().format() != FileFormat.PARQUET) {
            throw new UnsupportedOperationException("Iceberg Parquet row scan requires its original Parquet file");
        }
        return visitRows(openTask(table, schema, task), task, deletedPositions, consumer, exact, checkpoint);
    }

    private static CloseableIterable<Record> openTask(Table table, Schema schema, FileScanTask task) {
        // Project the SDK's manifest identity constants by field ID, including registered data files
        // that store only non-partition columns. All existing scan callers share the same SDK semantics.
        var constants = PartitionUtil.constantsMap(task, IdentityPartitionConverters::convertConstant);
        return FormatModelRegistry.readBuilder(task.file().format(), Record.class,
                        table.io().newInputFile(task.file().location()))
                .project(schema).idToConstant(constants).split(task.start(), task.length()).build();
    }

    private static long visitRows(CloseableIterable<Record> reader, FileScanTask task,
            LongPredicate deletedPositions, ObjLongConsumer<Record> consumer, boolean exact, Runnable checkpoint) {
        try (reader) {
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
