package org.pangrova.connector.paimon.fs;

import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.paimon.index.PaimonSnapshotAwareMetadata;
import org.pangrova.connector.paimon.read.PaimonRowExtractor;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.RowType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.NoSuchElementException;

/**
 * Reads column values from Paimon data files for index building.
 *
 * <p>Uses Paimon's read API with column projection to minimize I/O.
 * Null values are preserved as {@code null} in the output list.</p>
 */
public final class PaimonColumnValueReader implements ColumnValueReader {

    private final FileStoreTable table;
    private final Map<String, DataSplit> selectedFiles;

    /** Proves the requested physical facts in one scan and retains only the requested files. */
    public PaimonColumnValueReader(Table table, long snapshotId, List<SnapshotDataFile> requestedFiles) {
        this.table = ownedReadView(table);
        this.selectedFiles = selectedFiles(this.table, snapshotId, requestedFiles);
    }

    private static FileStoreTable ownedReadView(Table table) {
        if (!(table instanceof FileStoreTable physical)) {
            throw new IllegalArgumentException("Physical Paimon table is required for scalar reads");
        }
        // Copy the already selected schema and options, not dynamic options that
        // would re-enter SDK time travel and could resolve another schema.
        // The SDK shares catalog-owned FileIO and caches but gives us a private view.
        return physical.copy(physical.schema().copy(Map.copyOf(physical.options())));
    }

    private static Map<String, DataSplit> selectedFiles(
            Table table, long snapshotId, List<SnapshotDataFile> requested) {
        var expected = requested.stream().collect(Collectors.toUnmodifiableMap(SnapshotDataFile::path, file -> file));
        Map<String, DataSplit> files = new HashMap<>();
        for (Split split : table.newReadBuilder().newScan().plan().splits()) {
            if (!(split instanceof DataSplit data) || data.snapshotId() != snapshotId) {
                throw new IllegalStateException("Cannot prove Paimon scalar file snapshot identity");
            }
            for (int position = 0; position < data.dataFiles().size(); position++) {
                var file = data.dataFiles().get(position);
                var path = PaimonSnapshotAwareMetadata.dataFilePath(data, file);
                var wanted = expected.get(path);
                if (wanted == null) continue;
                if (!PaimonSnapshotAwareMetadata.describeFile(data, file).equals(wanted)) {
                    throw new IllegalArgumentException(
                            "Requested Paimon scalar file facts differ from selected snapshot");
                }
                requireIndependentlyReadable(data, position);
                // Retain one-file splits, not references to unrelated siblings
                // that happened to be coalesced into the SDK scan plan.
                if (files.putIfAbsent(path, singleFileSplit(data, file)) != null) {
                    throw new IllegalStateException("Duplicate scalar source file in selected Paimon snapshot");
                }
            }
        }
        if (!files.keySet().equals(expected.keySet())) {
            throw new IllegalArgumentException("Requested Paimon scalar files are absent from the selected snapshot");
        }
        return Map.copyOf(files);
    }

    private static void requireIndependentlyReadable(DataSplit split, int position) {
        var deletionFiles = split.deletionFiles();
        if (deletionFiles.isPresent() && deletionFiles.orElseThrow().size() != split.dataFiles().size()) {
            throw new IllegalArgumentException("Paimon deletion files do not align with selected data files");
        }
        if (!PaimonSnapshotAwareMetadata.isIndependentlyReadable(split, position)) {
            throw new IllegalArgumentException("Paimon scalar file requires merged or deletion-vector reads");
        }
    }

    @Override
    public RowCursor readColumns(String dataFilePath, List<String> columnNames)
            throws IOException {
        return openCursor(table, resolveSourceSplit(dataFilePath), columnNames, () -> {});
    }

    /** Read one already reconciled file using its caller-owned, original-version FileIO. */
    public static RowCursor openCursor(FileStoreTable table, DataSplit split, List<String> columnNames,
            Runnable checkpoint) throws IOException {
        checkpoint.run();
        RowType rowType = table.rowType();
        int[] projectedIndices = resolveColumnIndices(rowType, columnNames);
        DataType[] projectedTypes = resolveProjectedTypes(rowType, projectedIndices);

        ReadBuilder readBuilder = table.newReadBuilder()
                .withProjection(projectedIndices);

        try {
            RecordReader<InternalRow> reader = readBuilder.newRead()
                    .createReader(split);

            var cursor = new PaimonRowIterator(reader, columnNames.size(), projectedTypes, checkpoint);
            try {
                cursor.advanceBatch();
                return cursor;
            } catch (IOException | RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, cursor);
                throw failure;
            }
        } catch (Exception e) {
            throw new IOException("Failed to read columns from " + split.bucketPath(), e);
        }
    }

    private DataSplit resolveSourceSplit(String dataFilePath) throws IOException {
        DataSplit source = selectedFiles.get(dataFilePath);
        if (source == null) {
            throw new IOException("Data file is absent from the selected Paimon snapshot: " + dataFilePath);
        }
        return source;
    }

    private static DataSplit singleFileSplit(DataSplit dataSplit, DataFileMeta file) {
        return DataSplit.builder()
                .withSnapshot(dataSplit.snapshotId())
                .withPartition(dataSplit.partition())
                .withBucket(dataSplit.bucket())
                .withBucketPath(dataSplit.bucketPath())
                .withTotalBuckets(dataSplit.totalBuckets())
                .withDataFiles(List.of(file))
                .rawConvertible(dataSplit.rawConvertible())
                .build();
    }

    private static int[] resolveColumnIndices(RowType rowType, List<String> columnNames) {
        List<DataField> fields = rowType.getFields();
        int[] indices = new int[columnNames.size()];
        for (int i = 0; i < columnNames.size(); i++) {
            String colName = columnNames.get(i);
            int idx = findFieldIndex(fields, colName);
            if (idx < 0) {
                throw new IllegalArgumentException(
                        "Column '" + colName + "' not found in table schema");
            }
            indices[i] = idx;
        }
        return indices;
    }

    private static int findFieldIndex(List<DataField> fields, String name) {
        for (int i = 0; i < fields.size(); i++) {
            if (fields.get(i).name().equals(name)) {
                return i;
            }
        }
        return -1;
    }

    private static DataType[] resolveProjectedTypes(RowType rowType, int[] indices) {
        List<DataField> fields = rowType.getFields();
        DataType[] types = new DataType[indices.length];
        for (int i = 0; i < indices.length; i++) {
            types[i] = fields.get(indices[i]).type();
        }
        return types;
    }

    @Override
    public void close() {
        // Table lifecycle managed externally
    }

    private static final class PaimonRowIterator implements RowCursor {

        private final RecordReader<InternalRow> reader;
        private final int columnCount;
        private final Runnable checkpoint;
        private final DataType[] columnTypes;
        private RecordReader.RecordIterator<InternalRow> currentBatch;
        private InternalRow nextRow;
        private boolean closed;
        private boolean drained;

        PaimonRowIterator(RecordReader<InternalRow> reader, int columnCount,
                          DataType[] columnTypes, Runnable checkpoint) {
            this.checkpoint = checkpoint;
            this.reader = reader;
            this.columnCount = columnCount;
            this.columnTypes = columnTypes;
        }

        @Override
        public boolean hasNext() {
            if (closed) return false;
            if (nextRow != null) return true;
            try {
                advance();
            } catch (IOException failure) {
                ResourceCloser.closeOnFailure(failure, this);
                throw new RuntimeException("Failed to read next row", failure);
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, this);
                throw failure;
            }
            return nextRow != null;
        }

        @Override
        public List<Comparable<?>> next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            try {
                List<Comparable<?>> row = extractRow(nextRow);
                nextRow = null;
                return row;
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, this);
                throw failure;
            }
        }

        private List<Comparable<?>> extractRow(InternalRow internalRow) {
            List<Comparable<?>> values = new ArrayList<>(columnCount);
            for (int i = 0; i < columnCount; i++) {
                Object value = PaimonRowExtractor.getValue(internalRow, i, columnTypes[i]);
                if (value == null || value instanceof Comparable<?>) {
                    values.add((Comparable<?>) value);
                } else {
                    throw new IllegalArgumentException("Unqualified non-null Paimon scalar index value: "
                            + columnTypes[i].getTypeRoot());
                }
            }
            return values;
        }

        private void advance() throws IOException {
            while (currentBatch != null) {
                nextRow = currentBatch.next();
                if (nextRow != null) return;
                releaseBatch();
                advanceBatch();
            }
        }

        private void advanceBatch() throws IOException {
            checkpoint.run();
            currentBatch = reader.readBatch();
            if (currentBatch == null) close();
        }

        private void releaseBatch() {
            var batch = currentBatch;
            currentBatch = null;
            if (batch != null) batch.releaseBatch();
        }

        @Override
        public boolean isDrained() {
            return drained;
        }

        @Override
        public void close() throws IOException {
            if (closed) return;
            closed = true;
            nextRow = null;
            try {
                releaseBatch();
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, reader);
                throw failure;
            }
            reader.close();
            drained = true;
        }
    }
}
