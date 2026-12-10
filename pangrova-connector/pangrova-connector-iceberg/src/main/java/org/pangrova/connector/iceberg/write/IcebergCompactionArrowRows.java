package org.pangrova.connector.iceberg.write;

import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortDirection;
import org.apache.iceberg.SortKey;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericDataUtil;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.pangrova.batch.arrow.ArrowValueWriter;
import org.pangrova.batch.arrow.ColumnarBatch;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortBudget;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortKey;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortLayout;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * One original SDK whole-file sequence and its exact private Arrow sort layout.
 * The host owns all vector memory and the actual joined Native sort. Only one
 * SDK input reader and one pending detached row are owned here at a time.
 */
final class IcebergCompactionArrowRows implements AutoCloseable {
    private static final int MAX_BATCH_ROWS = 4_096;
    private static final long MAX_BATCH_BYTES = 8L * 1024 * 1024;
    private static final long CELL_OVERHEAD = 32;
    private static final int MAX_FIELD_DEPTH = 64;

    private final Table table;
    private final Schema schema;
    private final List<FileScanTask> tasks;
    private final Runnable active;
    private final InternalRecordWrapper internal;
    private final SortKey projection;
    private final List<Type> types;
    private final List<Type> keyTypes;
    private final NativeSortLayout layout;
    private final long rowBytes;
    private int nextFile;
    private long inputRows;
    private long outputRows;
    private IcebergCompactionRows.WholeFileInput source;
    private Object[] pending;

    IcebergCompactionArrowRows(Table table, List<FileScanTask> tasks, SortOrder order,
            long expectedRows, NativeSortBudget budget, Runnable active) {
        this.table = table;
        this.schema = table.schema();
        this.tasks = List.copyOf(tasks);
        this.active = active;
        SortOrder.checkCompatibility(order, schema);
        this.internal = new InternalRecordWrapper(schema.asStruct());
        this.projection = new SortKey(schema, order);
        this.types = schema.columns().stream().map(Types.NestedField::type).toList();
        var fields = new ArrayList<Field>();
        for (int i = 0; i < types.size(); i++) {
            var column = schema.columns().get(i);
            fields.add(wireField("payload_" + i, column.isOptional(), column.type()));
        }
        var keys = new ArrayList<NativeSortKey>();
        var projectedTypes = new ArrayList<Type>();
        for (var sort : order.fields()) {
            var type = sort.transform().getResultType(schema.findType(sort.sourceId()));
            keys.add(new NativeSortKey(fields.size(), sort.direction() == SortDirection.ASC,
                    sort.nullOrder() == NullOrder.NULLS_FIRST));
            // Transforms operate on the SDK's own internal primitive values,
            // including null propagation and temporal/bucket/truncate semantics.
            fields.add(wireField("key_" + projectedTypes.size(), true, type));
            projectedTypes.add(type);
        }
        this.keyTypes = List.copyOf(projectedTypes);
        int ordinal = fields.size();
        fields.add(field("physical_ordinal", false, new ArrowType.Int(64, true)));
        this.rowBytes = Math.multiplyExact(CELL_OVERHEAD,
                fields.stream().mapToLong(IcebergCompactionArrowRows::cells).reduce(0L, Math::addExact));
        // Leave room in the original allowance for Arrow capacity rounding,
        // C Data structures and the Native owned copy; no second allocation owner.
        long bytes = Math.min(MAX_BATCH_BYTES, Math.min(budget.hostArrowBytes() / 2,
                budget.veloxMemoryBytes() / 4));
        int rows = (int) Math.min(MAX_BATCH_ROWS, bytes / rowBytes);
        if (rows <= 0) throw new IllegalArgumentException("Iceberg Native sort allowance cannot hold a typed row");
        this.layout = new NativeSortLayout(new org.apache.arrow.vector.types.pojo.Schema(fields), keys,
                ordinal, expectedRows, rows, bytes);
        layout.requireWithin(budget);
    }

    NativeSortLayout layout() {
        return layout;
    }

    private static Field field(String name, boolean nullable, ArrowType type) {
        return new Field(name, new FieldType(nullable, type, null), List.of());
    }

    private static Field wireField(String name, boolean nullable, Type type) {
        return wireField(name, nullable, type, 0);
    }

    private static Field wireField(String name, boolean nullable, Type type, int depth) {
        if (depth > MAX_FIELD_DEPTH) {
            throw new UnsupportedOperationException("Iceberg Native sort field exceeds the canonical Arrow depth");
        }
        if (type.isStructType()) {
            var children = new ArrayList<Field>();
            for (var child : type.asStructType().fields()) {
                children.add(wireField("field_" + children.size(), child.isOptional(), child.type(), depth + 1));
            }
            return new Field(name, new FieldType(nullable, ArrowType.Struct.INSTANCE, null), children);
        }
        return field(name, nullable, wireType(type));
    }

    private static long cells(Field field) {
        return Math.addExact(1L, field.getChildren().stream().mapToLong(IcebergCompactionArrowRows::cells)
                .reduce(0L, Math::addExact));
    }

    private static ArrowType wireType(Type type) {
        return switch (type.typeId()) {
            case BOOLEAN -> new ArrowType.Bool();
            case INTEGER, DATE, FLOAT -> new ArrowType.Int(32, true);
            case LONG, TIME, TIMESTAMP, TIMESTAMP_NANO, DOUBLE -> new ArrowType.Int(64, true);
            case STRING -> new ArrowType.Utf8();
            case BINARY, FIXED, UUID -> new ArrowType.Binary();
            case DECIMAL -> {
                var decimal = (Types.DecimalType) type;
                yield new ArrowType.Decimal(decimal.precision(), decimal.scale(), 128);
            }
            default -> throw new UnsupportedOperationException(
                    "No exact scalar Iceberg Native sort layout for " + type);
        };
    }

    /** Populates the caller's fresh scoped batch, with exactly one physical EOF. */
    synchronized boolean next(VectorSchemaRoot batch) {
        requireLayout(batch);
        active.run();
        var writers = batch.getFieldVectors().stream().map(ArrowValueWriter::forVector).toList();
        int rows = 0;
        long bytes = 0;
        while (rows < layout.maxBatchRows()) {
            if (pending == null) pending = readNext();
            if (pending == null) break;
            long size = rowSize(pending);
            if (size > layout.maxBatchBytes()) {
                throw new IllegalArgumentException("Iceberg physical row exceeds its original Arrow batch allowance");
            }
            if (size > layout.maxBatchBytes() - bytes) break;
            if (rows == 0) {
                batch.getFieldVectors().forEach(vector -> vector.setInitialCapacity(
                        Math.min(256, layout.maxBatchRows())));
                batch.allocateNew();
            }
            for (int i = 0; i < pending.length; i++) writers.get(i).write(rows, pending[i]);
            pending = null;
            rows++;
            bytes += size;
        }
        batch.setRowCount(rows);
        long observedBytes = batch.getFieldVectors().stream().mapToLong(vector -> vector.getBufferSize()).sum();
        if (observedBytes > layout.maxBatchBytes()) {
            throw new IllegalStateException("Iceberg Arrow batch exceeds its original physical byte bound");
        }
        active.run();
        return rows > 0;
    }

    private Object[] readNext() {
        try {
            while (source != null || nextFile < tasks.size()) {
                if (source == null) {
                    source = IcebergCompactionRows.openWholeFile(table, schema, tasks.get(nextFile++), active);
                }
                Record row = source.next();
                if (row == null) {
                    source.close();
                    source = null;
                    continue;
                }
                if (inputRows >= layout.expectedRows()) {
                    throw new IllegalStateException("Iceberg Arrow source exceeded its original group rows");
                }
                Object[] values = encode(row);
                values[layout.stableOrdinal()] = inputRows;
                inputRows = Math.incrementExact(inputRows);
                return values;
            }
            if (inputRows != layout.expectedRows()) {
                throw new IllegalStateException("Iceberg Arrow source differs from its original group rows");
            }
            return null;
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot join original Iceberg source file", failure);
        }
    }

    private Object[] encode(Record row) {
        Object[] values = new Object[layout.schema().getFields().size()];
        try {
            projection.wrap(internal.wrap(row));
            for (int i = 0; i < types.size(); i++) {
                values[i] = wireValue(types.get(i), internal.get(i, Object.class), false);
            }
            for (int i = 0; i < keyTypes.size(); i++) {
                values[types.size() + i] = wireValue(keyTypes.get(i), projection.get(i, Object.class), true);
            }
            return values;
        } finally {
            for (int i = 0; i < keyTypes.size(); i++) projection.set(i, null);
            internal.wrap(null);
        }
    }

    private static Object wireValue(Type type, Object value, boolean key) {
        if (value == null) return null;
        return switch (type.typeId()) {
            case FLOAT -> {
                int bits = key ? Float.floatToIntBits((Float) value) : Float.floatToRawIntBits((Float) value);
                yield key && bits < 0 ? bits ^ Integer.MAX_VALUE : bits;
            }
            case DOUBLE -> {
                long bits = key ? Double.doubleToLongBits((Double) value) : Double.doubleToRawLongBits((Double) value);
                yield key && bits < 0 ? bits ^ Long.MAX_VALUE : bits;
            }
            case STRUCT -> {
                var struct = (StructLike) value;
                var fields = type.asStructType().fields();
                var result = new ArrayList<Object>(fields.size());
                for (int i = 0; i < fields.size(); i++) {
                    result.add(wireValue(fields.get(i).type(), struct.get(i, Object.class), false));
                }
                yield result;
            }
            case STRING -> value.toString();
            case FIXED, BINARY -> {
                var buffer = ((ByteBuffer) value).duplicate();
                byte[] detached = new byte[buffer.remaining()];
                buffer.get(detached);
                yield detached;
            }
            case UUID -> {
                var uuid = (UUID) value;
                // Iceberg 1.12 compares UUID with Java's signed high and low
                // halves. The sorted wire uses unsigned byte order, so flip
                // each key half's sign bit; the payload stays canonical.
                long high = uuid.getMostSignificantBits();
                long low = uuid.getLeastSignificantBits();
                yield ByteBuffer.allocate(16).putLong(key ? high ^ Long.MIN_VALUE : high)
                        .putLong(key ? low ^ Long.MIN_VALUE : low).array();
            }
            default -> value;
        };
    }

    private long rowSize(Object[] row) {
        long bytes = rowBytes;
        for (Object value : row) bytes = Math.addExact(bytes, variableBytes(value));
        return bytes;
    }

    private static long variableBytes(Object value) {
        if (value instanceof byte[] binary) return binary.length;
        if (value instanceof String string) return 4L * string.length();
        if (value instanceof List<?> fields) {
            long bytes = 0;
            for (Object field : fields) bytes = Math.addExact(bytes, variableBytes(field));
            return bytes;
        }
        return 0;
    }

    /** Decodes sorted batches synchronously into the existing official rolling writer. */
    synchronized void consume(VectorSchemaRoot batch, Consumer<Record> output) {
        requireLayout(batch);
        active.run();
        if (batch.getRowCount() <= 0 || batch.getRowCount() > layout.maxBatchRows()
                || batch.getRowCount() > layout.expectedRows() - outputRows) {
            throw new IllegalStateException("Iceberg Native sorted output differs from its original row bounds");
        }
        try (var view = ColumnarBatch.borrow(batch)) {
            // A record is a detached SDK row only for the duration of one write call.
            for (int row = 0; row < view.rowCount(); row++) {
                var ordinal = (Long) view.value(row, layout.stableOrdinal());
                if (ordinal == null || ordinal < 0 || ordinal >= layout.expectedRows()) {
                    throw new IllegalStateException("Iceberg Native sorted output lacks its original ordinal");
                }
                var result = GenericRecord.create(schema);
                for (int col = 0; col < types.size(); col++) {
                    result.set(col, sdkValue(types.get(col), view.value(row, col)));
                }
                output.accept(result);
                outputRows = Math.incrementExact(outputRows);
            }
        } catch (IOException impossible) {
            throw new UncheckedIOException("Cannot close borrowed Iceberg Arrow output", impossible);
        }
        active.run();
    }

    private static Object sdkValue(Type type, Object value) {
        if (value == null) return null;
        return switch (type.typeId()) {
            case STRUCT -> {
                var fields = type.asStructType().fields();
                var values = (Map<?, ?>) value;
                var result = GenericRecord.create(type.asStructType());
                for (int i = 0; i < fields.size(); i++) {
                    result.set(i, sdkValue(fields.get(i).type(), values.get("field_" + i)));
                }
                yield result;
            }
            case FLOAT -> Float.intBitsToFloat((Integer) value);
            case DOUBLE -> Double.longBitsToDouble((Long) value);
            case UUID -> {
                var bytes = ByteBuffer.wrap((byte[]) value);
                if (bytes.remaining() != 16) throw new IllegalStateException("Invalid Iceberg UUID payload size");
                yield new UUID(bytes.getLong(), bytes.getLong());
            }
            case FIXED, BINARY -> GenericDataUtil.internalToGeneric(type, ByteBuffer.wrap((byte[]) value));
            default -> GenericDataUtil.internalToGeneric(type, value);
        };
    }

    synchronized void requireComplete() {
        if (source != null || pending != null || nextFile != tasks.size()
                || inputRows != layout.expectedRows() || outputRows != layout.expectedRows()) {
            throw new IllegalStateException("Iceberg Native sort has not completed its original source and output");
        }
    }

    private void requireLayout(VectorSchemaRoot batch) {
        if (!layout.schema().equals(batch.getSchema())) {
            throw new IllegalArgumentException("Iceberg Native sort batch differs from its exact scalar schema");
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (source != null) {
            source.close();
            source = null;
        }
        pending = null;
    }
}
