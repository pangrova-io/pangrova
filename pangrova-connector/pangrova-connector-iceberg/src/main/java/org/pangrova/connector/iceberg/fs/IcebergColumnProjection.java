package org.pangrova.connector.iceberg.fs;

import org.apache.iceberg.Schema;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.index.ColumnValueReader.RowCursor;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

/** Shared scalar-file projection preserving the declared key order and stable field IDs. */
public final class IcebergColumnProjection {
    private IcebergColumnProjection() {}

    static RowCursor read(
            FileIO fileIO, Schema tableSchema, String dataFilePath, List<String> columnNames) throws IOException {
        return read(fileIO.newInputFile(dataFilePath), tableSchema, columnNames);
    }

    /** Decode rows from the supplied immutable file; this method cannot reopen storage by name. */
    public static RowCursor read(InputFile inputFile, Schema tableSchema, List<String> columnNames) throws IOException {
        Schema projectedSchema = tableSchema.select(columnNames);
        List<int[]> slots = columnNames.stream().map(name -> projectedSlots(projectedSchema, name)).toList();

        CloseableIterable<Record> records = Parquet.read(inputFile)
                .project(projectedSchema)
                .createReaderFunc(
                        fileSchema -> GenericParquetReaders.buildReader(projectedSchema, fileSchema))
                .build();

        return createRecordIterator(records, slots);
    }

    static RowCursor createRecordIterator(
            CloseableIterable<Record> records, List<int[]> slots) {
        final Iterator<Record> recordIterator;
        try {
            recordIterator = records.iterator();
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, records);
            throw failure;
        }
        return new IcebergRowCursor(records, recordIterator, slots);
    }

    private static final class IcebergRowCursor implements RowCursor {
        private final CloseableIterable<Record> records;
        private final Iterator<Record> recordIterator;
        private final List<int[]> slots;
        private boolean closed;
        private boolean drained;

        private IcebergRowCursor(CloseableIterable<Record> records,
                Iterator<Record> recordIterator, List<int[]> slots) {
            this.records = records;
            this.recordIterator = recordIterator;
            this.slots = slots;
        }

        @Override
        public boolean hasNext() {
            if (closed) return false;
            final boolean has;
            try {
                has = recordIterator.hasNext();
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, this);
                throw failure;
            }
            if (!has) {
                try {
                    close();
                } catch (IOException failure) {
                    throw new UncheckedIOException("Failed to close Iceberg scalar cursor", failure);
                }
            }
            return has;
        }

        @Override
        public List<Comparable<?>> next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            try {
                return extractRow(recordIterator.next(), slots);
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, this);
                throw failure;
            }
        }

        @Override
        public boolean isDrained() {
            return drained;
        }

        @Override
        public void close() throws IOException {
            if (closed) return;
            closed = true;
            records.close();
            drained = true;
        }
    }

    // Schema.select preserves table order, not the index declaration order. Resolve the
    // position of each requested field by its stable ID in the actual projected record.
    private static int[] projectedSlots(Schema projection, String name) {
        Types.NestedField field = projection.findField(name);
        var slots = new ArrayList<Integer>();
        if (field == null || !field.type().isPrimitiveType()
                || !findSlots(projection.asStruct(), field.fieldId(), slots)) {
            throw new IllegalArgumentException("Index projection requires a scalar struct field: " + name);
        }
        return slots.stream().mapToInt(Integer::intValue).toArray();
    }

    private static boolean findSlots(Types.StructType struct, int fieldId, List<Integer> path) {
        for (int i = 0; i < struct.fields().size(); i++) {
            var field = struct.fields().get(i);
            path.add(i);
            if (field.fieldId() == fieldId || field.type().isStructType()
                    && findSlots(field.type().asStructType(), fieldId, path)) {
                return true;
            }
            path.remove(path.size() - 1);
        }
        return false;
    }

    private static List<Comparable<?>> extractRow(Record record, List<int[]> slots) {
        List<Comparable<?>> row = new ArrayList<>(slots.size());
        for (int[] path : slots) {
            Object value = record;
            for (int position : path) {
                if (value == null) break;
                value = ((Record) value).get(position);
            }
            if (value == null || value instanceof Comparable<?>) {
                row.add((Comparable<?>) value);
            } else {
                throw new IllegalArgumentException("Unqualified non-null Iceberg scalar index value: "
                        + value.getClass().getName());
            }
        }
        return row;
    }
}
