package org.pangrova.connector.iceberg.write;

import org.pangrova.common.concurrency.NotThreadSafe;
import org.pangrova.batch.api.reader.ReadableBatch;
import org.pangrova.batch.api.reader.ColumnOrdinalIndex;
import org.pangrova.connector.api.data.ColumnarPageSink;
import org.pangrova.types.value.ColumnValue;
import org.pangrova.types.value.TypedRow;
import org.pangrova.batch.api.page.NativePage;
import org.pangrova.batch.codec.ConnectorBinaryPageCodec;
import org.pangrova.batch.api.page.Page;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructLikeWrapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * Base class for Iceberg page sinks that handles row conversion, value
 * coercion, and partition-aware file writing.
 *
 * <p>For unpartitioned tables, rows are written directly to a single data
 * file. For partitioned tables, rows are buffered in memory and grouped
 * by partition key at commit time, producing one data file per partition.</p>
 *
 * <p>Subclasses provide the metadata collection strategy via {@link #collectCommitMetadata()}.</p>
 *
 * <p>Not thread-safe: instances are confined to a single writer thread.</p>
 */
@NotThreadSafe
abstract sealed class AbstractIcebergPageSink implements ColumnarPageSink
        permits IcebergPageSink, IcebergOverwritePageSink {

    private static final Logger LOG = LoggerFactory.getLogger(AbstractIcebergPageSink.class);

    static final int MAX_OPEN_WRITERS = 128;

    protected final Table table;
    protected final Schema writeSchema;
    private final Schema parquetSafeSchema;
    protected final boolean partitioned;
    protected final String schemaName;
    protected final String tableName;
    private final Optional<Map<String, String>> encryptionProperties;
    private final String issuedObjectUri;
    private final org.pangrova.protocol.catalog.IcebergIssuedWrite issuedPartitions;
    private final Map<Long,Long> issuedPartitionRows;
    private final Map<Long,String> issuedPartitionUris;
    private final Map<Long,Long> writtenPartitionRows;

    /** Writer for unpartitioned tables; null when partitioned. */
    private final DataWriter<Record> writer;
    /** Per-partition writers for streaming partitioned writes; null when unpartitioned. */
    private final Map<StructLikeWrapper, DataWriter<Record>> partitionWriters;
    /** DataFiles from partition writers closed early due to MAX_OPEN_WRITERS limit. */
    private final List<DataFile> closedPartitionFiles;
    /** Partition key reused for routing; null when unpartitioned. */
    private final PartitionKey partitionKey;
    private final StructLikeWrapper partitionLookup;
    private final PartitionData partitionTemplate;
    /** Adapter for partition key evaluation; null when unpartitioned. */
    private final PartitionStructProjection partitionAdapter;

    private boolean finished;
    private boolean aborted;
    private boolean stopped;
    private byte[] commitMetadata;
    private final Map<DataWriter<Record>, String> ownedWriterPaths = new IdentityHashMap<>();
    private final Set<DataWriter<Record>> closedWriters =
            Collections.newSetFromMap(new IdentityHashMap<>());
    private final Set<String> ownedFilePaths = new LinkedHashSet<>();
    private final Set<String> deletedFilePaths = new LinkedHashSet<>();

    protected AbstractIcebergPageSink(IcebergWriteContext ctx) {
        this.issuedObjectUri = ctx.issuedObjectUri().orElse(null);
        this.issuedPartitions = ctx.issuedPartitionedAppend().orElse(null);
        this.issuedPartitionRows = issuedPartitions == null ? Map.of() : new java.util.HashMap<>();
        this.issuedPartitionUris = issuedPartitions == null ? Map.of() : new java.util.HashMap<>();
        this.writtenPartitionRows = issuedPartitions == null ? Map.of() : new java.util.HashMap<>();
        if (issuedPartitions != null) {
            var inventory=issuedPartitions.identityPartitions().orElseThrow();
            for(var tuple:inventory.tuples()) {
                issuedPartitionRows.put(tuple.value(),tuple.rows());
                issuedPartitionUris.put(tuple.value(),inventory.uri(issuedPartitions,tuple));
            }
        }
        this.table = ctx.table();
        this.writeSchema = ctx.writeSchema();
        this.parquetSafeSchema = IcebergValueCoercion.sanitizeSchemaForParquet(writeSchema);
        this.schemaName = ctx.schemaName();
        this.tableName = ctx.tableName();
        this.encryptionProperties = ctx.encryptionProperties();
        this.partitioned = table.spec().isPartitioned();
        this.writer = partitioned ? null : initUnpartitionedWriter();
        if (partitioned) {
            this.partitionWriters = new LinkedHashMap<>();
            this.closedPartitionFiles = new ArrayList<>();
            this.partitionKey = new PartitionKey(table.spec(), writeSchema);
            this.partitionLookup = StructLikeWrapper.forType(table.spec().partitionType());
            this.partitionTemplate = new PartitionData(table.spec().partitionType());
            this.partitionAdapter = new PartitionStructProjection(writeSchema);
        } else {
            this.partitionWriters = null;
            this.closedPartitionFiles = new ArrayList<>();
            this.partitionKey = null;
            this.partitionLookup = null;
            this.partitionTemplate = null;
            this.partitionAdapter = null;
        }
    }

    @Override
    public void appendPage(Page page) {
        for (TypedRow row : page.rows()) {
            writeRecord(convertRow(row));
        }
    }

    /**
     * Converts and writes each row synchronously without retaining the caller's batch.
     *
     * @param batch caller-owned batch, with missing target columns using their schema write default
     */
    @Override
    public void appendColumnarBatch(ReadableBatch batch) {
        List<Types.NestedField> fields = writeSchema.columns();
        List<String> columns = batch.columns();
        var sourceOrdinals = ColumnOrdinalIndex.firstOccurrences(columns);
        int[] ordinals = new int[fields.size()];
        for (int column = 0; column < fields.size(); column++) {
            ordinals[column] = sourceOrdinals.ordinal(fields.get(column).name());
        }
        int rowCount = batch.rowCount();
        for (int row = 0; row < rowCount; row++) {
            GenericRecord record = GenericRecord.create(parquetSafeSchema);
            for (int column = 0; column < fields.size(); column++) {
                var field = fields.get(column);
                Object coerced = ordinals[column] < 0 ? IcebergValueCoercion.omittedValue(field)
                        : IcebergValueCoercion.coerceValue(
                                batch.value(row, ordinals[column]), field.type(), field.name());
                if (field.type().typeId() != org.apache.iceberg.types.Type.TypeID.UNKNOWN) {
                    record.setField(field.name(), coerced);
                }
            }
            writeRecord(record);
        }
    }

    @Override
    public void appendNativePage(NativePage page) {
        appendPage(ConnectorBinaryPageCodec.toPage(page));
    }

    private void writeRecord(GenericRecord record) {
        if (stopped) throw new IllegalStateException("Iceberg write sink has stopped accepting rows");
        if (partitioned) {
            writeToPartition(record);
        } else {
            writer.write(record);
        }
    }

    private void writeToPartition(GenericRecord record) {
        partitionAdapter.wrap(record);
        partitionKey.partition(partitionAdapter);
        if(issuedPartitions!=null) {
            var value=partitionKey.get(0,Long.class);
            var remaining=issuedPartitionRows.get(value);
            if(remaining==null || writtenPartitionRows.merge(value,1L,Math::addExact)>remaining) {
                stopped=true;
                throw new IllegalStateException("Unissued Iceberg partition or more rows than original SQL");
            }
        }
        // Display paths can collide (e.g. NULL and the string 'null'). Use the
        // SDK's typed partition comparator and persist only deep-copied keys.
        DataWriter<Record> pw = partitionWriters.get(partitionLookup.set(partitionKey));
        if (pw == null) {
            if (partitionWriters.size() >= MAX_OPEN_WRITERS) {
                evictLruPartitionWriter();
            }
            PartitionData partition = partitionTemplate.copyFor(partitionKey);
            pw = initPartitionWriter(partition);
            partitionWriters.put(partitionLookup.copyFor(partition), pw);
        }
        pw.write(record);
    }

    private void evictLruPartitionWriter() {
        var iterator = partitionWriters.entrySet().iterator();
        if (!iterator.hasNext()) {
            return;
        }
        var lruEntry = iterator.next();
        try {
            closeWriter(lruEntry.getValue());
            closedPartitionFiles.add(lruEntry.getValue().toDataFile());
            iterator.remove();
            // Preserve the exact path for abort, not the closed encoder and its
            // buffers. The live writer set remains bounded by the LRU limit.
            ownedWriterPaths.remove(lruEntry.getValue());
            closedWriters.remove(lruEntry.getValue());
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to close evicted partition writer", e);
        }
    }

    private DataWriter<Record> initPartitionWriter(PartitionData partition) {
        PartitionSpec spec = table.spec();
        String filePath = issuedPartitions==null ? IcebergOrdinaryDataLocations.newLocation(table, spec, partition,
                UUID.randomUUID() + ".parquet") : java.util.Objects.requireNonNull(
                        issuedPartitionUris.get(partition.get(0,Long.class)),"Unissued Iceberg partition");
        OutputFile outputFile = table.io().newOutputFile(filePath);
        try {
            var builder = Parquet.writeData(outputFile)
                    .forTable(table)
                    .schema(parquetSafeSchema)
                    .createWriterFunc(GenericParquetWriter::create)
                    .overwrite()
                    .withSpec(spec)
                    .withPartition(partition);
            applyEncryptionProperties(builder);
            DataWriter<Record> result = builder.build();
            ownedWriterPaths.put(result, filePath);
            ownedFilePaths.add(filePath);
            return result;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to initialize partition writer", e);
        }
    }

    @Override
    public byte[] finishWithMetadata() {
        if (aborted) {
            return new byte[0];
        }
        if (finished) return commitMetadata.clone();
        if (stopped) throw new IllegalStateException("Iceberg write sink cannot finish after failure");
        stopped = true;
        if(issuedPartitions!=null && !writtenPartitionRows.equals(issuedPartitionRows)) {
            throw new IllegalStateException("Iceberg writer did not consume its complete original partition roster");
        }
        commitMetadata = collectCommitMetadata();
        finished = true;
        return commitMetadata.clone();
    }

    @Override
    public void abort() {
        if (finished || aborted) {
            return;
        }
        stopped = true;
        deletePartialFiles();
        aborted = true;
    }

    /**
     * Deletes partial data files written by this sink that have not been committed.
     * Called during abort to prevent orphan files from accumulating in storage.
     */
    private void deletePartialFiles() {
        // Do not delete a file until all live writers have actually closed.
        close();
        // Exact Worker allocation remains held in the durable V156 inventory. No path-only deletion.
        if (issuedObjectUri != null || issuedPartitions != null) return;
        Throwable failure = null;
        for (String path : ownedFilePaths) {
            try {
                deleteWriterFile(path);
            } catch (RuntimeException | Error cleanup) {
                if (failure == null) {
                    failure = cleanup;
                } else if (failure != cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
        }
        if (failure instanceof Error error) {
            throw error;
        }
        if (failure instanceof RuntimeException runtime) {
            throw runtime;
        }
    }

    private void deleteWriterFile(String path) {
        if (deletedFilePaths.contains(path)) return;
        table.io().deleteFile(path);
        deletedFilePaths.add(path);
        LOG.info("event=abort_partial_file_deleted table={}.{} path={}",
                schemaName, tableName, path);
    }

    @Override
    public void close() {
        stopped = true;
        visitAllWriters(dataWriter -> {
            try {
                closeWriter(dataWriter);
            } catch (IOException failure) {
                throw new UncheckedIOException("Failed to close Iceberg writer", failure);
            }
        });
    }

    /**
     * Subclass-specific commit metadata collection.
     * Closes writers, collects DataFile descriptors, and serializes
     * them as commit metadata bytes WITHOUT performing catalog commit.
     *
     * @return serialized commit metadata fragments
     */
    protected abstract byte[] collectCommitMetadata();

    /**
     * Returns the unpartitioned writer. Only valid for unpartitioned tables.
     */
    protected DataWriter<Record> unpartitionedWriter() {
        return writer;
    }

    /** Shares the actual close progress with abort and final resource release. */
    protected void closeUnpartitionedWriterForCommit() throws IOException {
        closeWriter(writer);
    }

    private DataWriter<Record> initUnpartitionedWriter() {
        String filePath = issuedObjectUri == null
                ? IcebergOrdinaryDataLocations.newLocation(table, UUID.randomUUID() + ".parquet") : issuedObjectUri;
        OutputFile outputFile = table.io().newOutputFile(filePath);
        try {
            var builder = Parquet.writeData(outputFile)
                    .forTable(table)
                    .schema(parquetSafeSchema)
                    .createWriterFunc(GenericParquetWriter::create)
                    .overwrite()
                    .withSpec(PartitionSpec.unpartitioned());
            applyEncryptionProperties(builder);
            DataWriter<Record> result = builder.build();
            ownedWriterPaths.put(result, filePath);
            ownedFilePaths.add(filePath);
            return result;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to initialize Parquet writer", e);
        }
    }

    private void closeWriter(DataWriter<Record> dataWriter) throws IOException {
        if (closedWriters.contains(dataWriter)) return;
        dataWriter.close();
        closedWriters.add(dataWriter);
    }

    private void visitAllWriters(Consumer<DataWriter<Record>> operation) {
        Throwable failure = null;
        for (DataWriter<Record> dataWriter : ownedWriterPaths.keySet()) {
            try {
                operation.accept(dataWriter);
            } catch (RuntimeException | Error cleanup) {
                if (failure == null) {
                    failure = cleanup;
                } else if (failure != cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
        }
        if (failure instanceof Error error) {
            throw error;
        }
        if (failure instanceof RuntimeException runtime) {
            throw runtime;
        }
    }

    /**
     * Applies Parquet encryption properties to the writer builder if configured.
     * Properties are pre-resolved key bytes passed via IcebergWriteContext.
     */
    private void applyEncryptionProperties(Parquet.DataWriteBuilder builder) {
        encryptionProperties.ifPresent(props ->
                props.forEach(builder::set));
    }

    /**
     * Closes and collects DataFiles from all per-partition writers.
     * Each writer produces one DataFile.
     */
    protected List<DataFile> closeAndCollectPartitionFiles() {
        List<DataFile> files = new ArrayList<>(closedPartitionFiles);
        IOException firstFailure = null;
        for (DataWriter<Record> pw : partitionWriters.values()) {
            try {
                closeWriter(pw);
                files.add(pw.toDataFile());
            } catch (IOException e) {
                if (firstFailure == null) {
                    firstFailure = e;
                } else {
                    firstFailure.addSuppressed(e);
                }
                LOG.warn("event=partition_writer_close_failed table={}.{} error={}",
                        schemaName, tableName, e.getMessage());
            }
        }
        if (firstFailure != null) {
            throw new UncheckedIOException(
                    "Failed to close one or more partition writers", firstFailure);
        }
        return files;
    }

    /**
     * Returns whether any partitioned records have been written.
     */
    protected boolean hasPartitionedData() {
        return partitionWriters != null && !partitionWriters.isEmpty();
    }

    /**
     * Converts a {@link TypedRow} to an Iceberg {@link GenericRecord}.
     * Uses parquetSafeSchema for GenericRecord creation (Parquet-compatible types)
     * but iterates writeSchema for type-aware coercion of v3 special types.
     */
    protected GenericRecord convertRow(TypedRow row) {
        GenericRecord record = GenericRecord.create(parquetSafeSchema);
        for (Types.NestedField field : writeSchema.columns()) {
            Object coerced = row.containsColumn(field.name())
                    ? IcebergValueCoercion.coerceValue(
                            ColumnValue.toRaw(row.get(field.name())), field.type(), field.name())
                    : IcebergValueCoercion.omittedValue(field);
            if (field.type().typeId() != org.apache.iceberg.types.Type.TypeID.UNKNOWN) {
                record.setField(field.name(), coerced);
            }
        }
        return record;
    }
}
