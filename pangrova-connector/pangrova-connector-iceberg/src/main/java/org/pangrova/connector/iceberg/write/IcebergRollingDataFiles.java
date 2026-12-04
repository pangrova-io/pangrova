package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** Owns exactly one rolling SDK writer. Only successful close yields a data-file descriptor. */
final class IcebergRollingDataFiles implements AutoCloseable {
    private final Table table;
    private final Schema schema;
    private final PartitionSpec spec;
    private final org.apache.iceberg.StructLike partition;
    private final long targetBytes;
    private final SortOrder order;
    private final String stagedPathPrefix;
    private final int maxFiles;
    private final long maxBytes;
    private final Runnable beforeIo;
    private final List<DataFile> files = new ArrayList<>();
    private long completedBytes;
    private DataWriter<Record> current;

    IcebergRollingDataFiles(Table table, Schema schema, PartitionSpec spec,
            org.apache.iceberg.StructLike partition, long targetBytes, SortOrder order, String stagedPathPrefix) {
        this(table, schema, spec, partition, targetBytes, order, stagedPathPrefix,
                Integer.MAX_VALUE, Long.MAX_VALUE, () -> {});
    }

    IcebergRollingDataFiles(Table table, Schema schema, PartitionSpec spec,
            org.apache.iceberg.StructLike partition, long targetBytes, SortOrder order, String stagedPathPrefix,
            int maxFiles, long maxBytes, Runnable beforeIo) {
        this.table = table;
        this.schema = schema;
        this.spec = spec;
        this.partition = partition;
        this.targetBytes = targetBytes;
        this.order = order;
        this.stagedPathPrefix = stagedPathPrefix;
        this.maxFiles = maxFiles;
        this.maxBytes = maxBytes;
        this.beforeIo = beforeIo;
    }

    void write(Record row) {
        try {
            if (current == null) {
                if (files.size() >= maxFiles || completedBytes >= maxBytes) {
                    throw new IllegalStateException("Iceberg compaction exceeds its admitted stage output");
                }
                beforeIo.run();
                current = newWriter(table, schema, spec, partition, order, stagedPathPrefix);
            }
            current.write(row);
            if (current.length() >= targetBytes) {
                finishCurrent();
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to write streamed compacted row", failure);
        }
    }

    List<DataFile> finish() throws IOException {
        finishCurrent();
        return List.copyOf(files);
    }

    private void finishCurrent() throws IOException {
        if (current != null) {
            beforeIo.run();
            var writer = current;
            writer.close();
            current = null;
            var file = writer.toDataFile();
            if (file.fileSizeInBytes() > maxBytes - completedBytes) {
                throw new IllegalStateException("Iceberg compaction exceeds its admitted stage output bytes");
            }
            completedBytes += file.fileSizeInBytes();
            files.add(file);
        }
    }

    @Override
    public void close() throws IOException {
        // A failure does not publish a partial descriptor. Leave the owner
        // available until close finishes; the reserved FileIO separately
        // accounts for all original physical I/O and uncertain receipts.
        if (current != null) {
            current.close();
            current = null;
        }
    }

    private static DataWriter<Record> newWriter(Table table, Schema schema,
            PartitionSpec spec, org.apache.iceberg.StructLike partition, SortOrder order, String stagedPathPrefix)
            throws IOException {
        String name = UUID.randomUUID() + ".parquet";
        String path = stagedPathPrefix == null
                ? table.locationProvider().newDataLocation(spec, partition, name)
                : stagedPathPrefix + name;
        OutputFile outputFile = table.io().newOutputFile(path);
        return Parquet.writeData(outputFile)
                .forTable(table)
                .schema(schema)
                .withSpec(spec)
                .withPartition(partition)
                .withSortOrder(order)
                .createWriterFunc(GenericParquetWriter::create)
                .overwrite()
                .build();
    }
}
