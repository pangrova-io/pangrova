package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.orc.GenericOrcWriter;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.orc.ORC;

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
    private final FileFormat format;
    private final String stagedPathPrefix;
    private final int maxFiles;
    private final long maxBytes;
    private final Runnable beforeIo;
    private final Runnable reserveOutput;
    private final boolean bounded;
    private final IcebergCompactionSortKeys sortedOutput;
    private final List<DataFile> files = new ArrayList<>();
    private long completedBytes;
    private DataWriter<Record> current;

    /** The ordinary local owner selects its table's qualified output format. */
    IcebergRollingDataFiles(Table table, Schema schema, PartitionSpec spec,
            org.apache.iceberg.StructLike partition, long targetBytes, SortOrder order, String stagedPathPrefix,
            FileFormat format) {
        this(table, schema, spec, partition, targetBytes, order, stagedPathPrefix, format,
                OutputBudget.unlimited());
    }

    record OutputBudget(int maxFiles, long maxBytes, Runnable beforeIo, boolean bounded) {
        static OutputBudget unlimited() {
            return new OutputBudget(Integer.MAX_VALUE, Long.MAX_VALUE, () -> {}, false);
        }

        static OutputBudget limited(int maxFiles, long maxBytes, Runnable beforeIo) {
            return new OutputBudget(maxFiles, maxBytes, beforeIo, true);
        }
    }

    IcebergRollingDataFiles(Table table, Schema schema, PartitionSpec spec,
            org.apache.iceberg.StructLike partition, long targetBytes, SortOrder order, String stagedPathPrefix,
            FileFormat format, OutputBudget budget) {
        this(table, schema, spec, partition, targetBytes, order, stagedPathPrefix, format, budget, () -> {});
    }

    /** Allows one ordinary partition-routing owner to bound all of its rolling writers together. */
    IcebergRollingDataFiles(Table table, Schema schema, PartitionSpec spec,
            org.apache.iceberg.StructLike partition, long targetBytes, SortOrder order, String stagedPathPrefix,
            FileFormat format, OutputBudget budget, Runnable reserveOutput) {
        this.table = table;
        this.schema = schema;
        this.spec = spec;
        this.partition = partition;
        this.targetBytes = targetBytes;
        this.order = order;
        this.format = format;
        this.stagedPathPrefix = stagedPathPrefix;
        this.maxFiles = budget.maxFiles();
        this.maxBytes = budget.maxBytes();
        this.beforeIo = budget.beforeIo();
        this.reserveOutput = java.util.Objects.requireNonNull(reserveOutput);
        this.bounded = budget.bounded();
        this.sortedOutput = order == null || order.isUnsorted() ? null : new IcebergCompactionSortKeys(schema, order);
    }

    void write(Record row) {
        // Preserve order across rolling file boundaries, including equal transformed keys.
        if (sortedOutput != null) sortedOutput.requireNext(row);
        writeRow(row);
    }

    /** The actual Native sorted owner carries the original stable physical ordinal. */
    void writeSorted(Record row, long physicalOrdinal) {
        if (sortedOutput == null || physicalOrdinal < 0) {
            throw new IllegalArgumentException("The original sorted output order and physical ordinal are required");
        }
        sortedOutput.requireNext(row, physicalOrdinal);
        writeRow(row);
    }

    private void writeRow(Record row) {
        try {
            if (current == null) {
                if (files.size() >= maxFiles || completedBytes >= maxBytes) {
                    throw new IllegalStateException("Iceberg compaction exceeds its admitted stage output");
                }
                beforeIo.run();
                reserveOutput.run();
                current = newWriter(table, schema, spec, partition, order, stagedPathPrefix, format,
                        bounded ? targetBytes : 0L);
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
            if (sortedOutput != null && !java.util.Objects.equals(file.sortOrderId(), order.orderId())) {
                throw new IllegalStateException("Iceberg SDK output differs from its original sort metadata");
            }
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

    static String newOrdinaryDataLocation(LocationProvider provider, PartitionSpec spec,
            org.apache.iceberg.StructLike partition, String name) {
        // The partitioned SDK overload inserts an empty key segment for an unpartitioned spec.
        return spec.isUnpartitioned() ? provider.newDataLocation(name)
                : provider.newDataLocation(spec, partition, name);
    }

    private static DataWriter<Record> newWriter(Table table, Schema schema,
            PartitionSpec spec, org.apache.iceberg.StructLike partition, SortOrder order, String stagedPathPrefix,
            FileFormat format, long boundedTarget) throws IOException {
        String name = format.addExtension(UUID.randomUUID().toString());
        String path = stagedPathPrefix == null
                ? newOrdinaryDataLocation(table.locationProvider(), spec, partition, name)
                : stagedPathPrefix + name;
        OutputFile outputFile = table.io().newOutputFile(path);
        return switch (format) {
            case PARQUET -> Parquet.writeData(outputFile).forTable(table).schema(schema)
                    .withSpec(spec).withPartition(partition).withSortOrder(order)
                    .createWriterFunc(GenericParquetWriter::create).overwrite().build();
            case ORC -> {
                var writer = ORC.writeData(outputFile).forTable(table).schema(schema)
                        .withSpec(spec).withPartition(partition).withSortOrder(order)
                        .createWriterFunc(GenericOrcWriter::buildWriter).overwrite();
                if (boundedTarget > 0) {
                    writer.set(TableProperties.ORC_STRIPE_SIZE_BYTES,
                            Long.toString(IcebergCompactionOutputPolicy.boundedOrcStripe(table, boundedTarget)));
                }
                yield writer.build();
            }
            default -> throw new UnsupportedOperationException("Unsupported Iceberg compaction output " + format);
        };
    }
}
