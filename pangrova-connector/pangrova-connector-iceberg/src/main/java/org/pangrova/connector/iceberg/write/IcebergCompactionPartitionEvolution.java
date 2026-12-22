package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.actions.RewriteFileGroup;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.util.StructLikeWrapper;
import org.pangrova.connector.iceberg.read.IcebergDataFileReader;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;

/**
 * Repartitions ordinary unsorted, whole-file groups into the SDK planner's
 * current output spec. No retained, delete-bearing or sorted rewrite uses this
 * route. Open writer count and the shared physical output count are bounded;
 * highly interleaved partitions can still produce smaller files on eviction.
 */
final class IcebergCompactionPartitionEvolution implements AutoCloseable {
    private static final int MAX_ACTIVE_PARTITIONS = 8;

    private final Table table;
    private final long targetBytes;
    private final FileFormat format;
    private final PartitionKey key;
    private final InternalRecordWrapper input;
    private final PartitionData template;
    private final StructLikeWrapper lookup;
    private final LinkedHashMap<StructLikeWrapper, IcebergRollingDataFiles> active =
            new LinkedHashMap<>(16, 0.75f, true);
    private final List<DataFile> outputs = new ArrayList<>();
    private int remainingFiles;

    private IcebergCompactionPartitionEvolution(Table table, long targetBytes, FileFormat format, int maxFiles) {
        this.table = table;
        this.targetBytes = targetBytes;
        this.format = format;
        this.remainingFiles = maxFiles;
        this.key = new PartitionKey(table.spec(), table.schema());
        this.input = new InternalRecordWrapper(table.schema().asStruct());
        this.template = new PartitionData(table.spec().partitionType());
        this.lookup = StructLikeWrapper.forType(table.spec().partitionType());
    }

    static boolean accepts(Table table, RewriteFileGroup group) {
        int current = table.spec().specId();
        return group.outputSpecId() == current
                && (table.sortOrder() == null || table.sortOrder().isUnsorted())
                && group.fileScanTasks().stream().anyMatch(task -> task.spec().specId() != current)
                && group.fileScanTasks().stream().allMatch(IcebergCompactionPartitionEvolution::wholePlainFile);
    }

    private static boolean wholePlainFile(FileScanTask task) {
        return task.deletes().isEmpty() && task.residual().op() == Expression.Operation.TRUE && task.start() == 0
                && task.length() == task.file().fileSizeInBytes()
                && IcebergDataFileReader.supports(task.file().format());
    }

    static List<DataFile> rewrite(Table table, List<FileScanTask> files, long targetBytes, FileFormat format,
            int maxOutputFiles) {
        try (var output = new IcebergCompactionPartitionEvolution(table, targetBytes, format, maxOutputFiles)) {
            long rows = 0;
            for (var file : files) {
                var transfer = IcebergCompactionRows.readExactDeleteEffect(table, file, output::write, () -> {});
                rows = Math.addExact(rows, transfer.survivingRows());
            }
            var result = output.finish();
            IcebergCompactionRows.requireFinalizedRows(result, rows);
            return result;
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to finish Iceberg evolved partition rewrite", failure);
        }
    }

    private void write(Record row) {
        key.partition(input.wrap(row));
        var writer = active.get(lookup.set(key));
        if (writer == null) {
            if (active.size() == MAX_ACTIVE_PARTITIONS) {
                try {
                    finishOldest();
                } catch (IOException failure) {
                    throw new UncheckedIOException("Failed to finish an Iceberg evolved partition", failure);
                }
            }
            var partition = template.copyFor(key);
            writer = new IcebergRollingDataFiles(table, table.schema(), table.spec(), partition,
                    targetBytes, SortOrder.unsorted(), null, format, IcebergRollingDataFiles.OutputBudget.unlimited(),
                    this::reserveFile);
            active.put(lookup.copyFor(partition), writer);
        }
        writer.write(row);
    }

    private void reserveFile() {
        if (remainingFiles <= 0) {
            throw new IllegalStateException("Iceberg evolved partition output exceeds its bounded commit inventory");
        }
        remainingFiles--;
    }

    private void finishOldest() throws IOException {
        var iterator = active.values().iterator();
        var writer = iterator.next();
        outputs.addAll(writer.finish());
        writer.close();
        iterator.remove();
    }

    private List<DataFile> finish() throws IOException {
        while (!active.isEmpty()) finishOldest();
        return List.copyOf(outputs);
    }

    @Override
    public void close() throws IOException {
        Throwable first = null;
        for (var writer : active.values()) {
            try {
                writer.close();
            } catch (IOException | RuntimeException | Error failure) {
                if (first == null) {
                    first = failure;
                } else if (first != failure) {
                    first.addSuppressed(failure);
                }
            }
        }
        if (first instanceof IOException failure) throw failure;
        if (first instanceof RuntimeException failure) throw failure;
        if (first instanceof Error failure) throw failure;
        active.clear();
    }
}
