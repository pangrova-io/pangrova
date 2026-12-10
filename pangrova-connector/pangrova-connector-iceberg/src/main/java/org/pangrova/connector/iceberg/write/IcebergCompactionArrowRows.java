package org.pangrova.connector.iceberg.write;

import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.BaseRepeatedValueVector;
import org.apache.arrow.vector.complex.MapVector;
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
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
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
    private final boolean nestedKeys;
    private final SortKey projection;
    private final List<Type> types;
    private final List<Type> keyTypes;
    private final NativeSortLayout layout;
    private final long rowBytes;
    private int nextFile;
    private long inputRows;
    private long outputRows;
    private IcebergCompactionRows.WholeFileInput source;
    private Pending pending;
    private final Map<Type, GenericCell> genericCells = new HashMap<>();

    IcebergCompactionArrowRows(Table table, List<FileScanTask> tasks, SortOrder order,
            long expectedRows, NativeSortBudget budget, Runnable active) {
        this.table = table;
        this.schema = table.schema();
        this.tasks = List.copyOf(tasks);
        this.active = active;
        SortOrder.checkCompatibility(order, schema);
        this.internal = new InternalRecordWrapper(schema.asStruct());
        var topFields = schema.columns().stream().map(Types.NestedField::fieldId)
                .collect(java.util.stream.Collectors.toSet());
        this.nestedKeys = order.fields().stream().anyMatch(sort -> !topFields.contains(sort.sourceId()));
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
        if (type.isListType()) {
            var list = type.asListType();
            var element = wireField(BaseRepeatedValueVector.DATA_VECTOR_NAME, list.isElementOptional(),
                    list.elementType(), depth + 1);
            return new Field(name, new FieldType(nullable, ArrowType.List.INSTANCE, null), List.of(element));
        }
        if (type.isMapType()) {
            var map = type.asMapType();
            // Arrow MAP entries have the canonical non-null struct and key.
            var key = wireField(MapVector.KEY_NAME, false, map.keyType(), depth + 1);
            var value = wireField(MapVector.VALUE_NAME, map.isValueOptional(), map.valueType(), depth + 1);
            var entry = new Field(MapVector.DATA_VECTOR_NAME, FieldType.notNullable(ArrowType.Struct.INSTANCE),
                    List.of(key, value));
            return new Field(name, new FieldType(nullable, new ArrowType.Map(false), null), List.of(entry));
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
            long size = pending.bytes();
            if (size > layout.maxBatchBytes() - bytes) break;
            if (rows == 0) {
                batch.getFieldVectors().forEach(vector -> vector.setInitialCapacity(
                        Math.min(256, layout.maxBatchRows())));
                batch.allocateNew();
            }
            var values = pending.values();
            for (int i = 0; i < values.length; i++) writers.get(i).write(rows, values[i]);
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

    private Pending readNext() {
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
                var encoded = encode(row);
                encoded.values()[layout.stableOrdinal()] = inputRows;
                inputRows = Math.incrementExact(inputRows);
                return encoded;
            }
            if (inputRows != layout.expectedRows()) {
                throw new IllegalStateException("Iceberg Arrow source differs from its original group rows");
            }
            return null;
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot join original Iceberg source file", failure);
        }
    }

    private record Pending(Object[] values, long bytes) {}

    /** Admit variable descendants before making a detached Java copy. */
    private static final class RowBudget {
        private final long limit;
        private long bytes;

        RowBudget(long base, long limit) {
            this.limit = limit;
            charge(base);
        }

        void charge(long amount) {
            if (amount < 0 || amount > limit - bytes) {
                throw new IllegalArgumentException("Iceberg physical row exceeds its original Arrow batch allowance");
            }
            bytes += amount;
        }
    }

    /** Reuses the official SDK generic-to-internal scalar conversion for collection elements. */
    private static final class GenericCell {
        private final GenericRecord record;
        private final InternalRecordWrapper wrapper;
        private final long cells;

        GenericCell(Type type) {
            var schema = Types.StructType.of(Types.NestedField.optional(1, "value", type));
            record = GenericRecord.create(schema);
            wrapper = new InternalRecordWrapper(schema);
            cells = IcebergCompactionArrowRows.cells(wireField("value", true, type));
        }
    }

    private GenericCell genericCell(Type type) {
        return genericCells.computeIfAbsent(type, GenericCell::new);
    }

    private Object wireGeneric(Type type, Object value, RowBudget budget) {
        if (value == null) return null;
        if (type.isStructType()) {
            var struct = (StructLike) value;
            var fields = type.asStructType().fields();
            var result = new ArrayList<Object>(fields.size());
            for (int i = 0; i < fields.size(); i++) {
                result.add(wireGeneric(fields.get(i).type(), struct.get(i, Object.class), budget));
            }
            return result;
        }
        if (type.isListType() || type.isMapType()) return wireValue(type, value, false, budget);
        var cell = genericCell(type);
        cell.record.set(0, value);
        try {
            return wireValue(type, cell.wrapper.wrap(cell.record).get(0, Object.class), false, budget);
        } finally {
            cell.wrapper.wrap(null);
            cell.record.set(0, null);
        }
    }

    private Pending encode(Record row) {
        Object[] values = new Object[layout.schema().getFields().size()];
        var budget = new RowBudget(rowBytes, layout.maxBatchBytes());
        // The SDK captures nested wrappers in its converters. Scope those to
        // this row when a key actually traverses a nested struct, rather than
        // retaining a prior nested row inside a cached converter.
        var keyRow = nestedKeys ? new InternalRecordWrapper(schema.asStruct()) : internal;
        try {
            projection.wrap(keyRow.wrap(row));
            for (int i = 0; i < types.size(); i++) {
                var type = types.get(i);
                values[i] = type.isStructType() ? wireGeneric(type, row.get(i), budget)
                        : wireValue(type, keyRow.get(i, Object.class), false, budget);
            }
            for (int i = 0; i < keyTypes.size(); i++) {
                values[types.size() + i] = wireValue(keyTypes.get(i), projection.get(i, Object.class), true, budget);
            }
            return new Pending(values, budget.bytes);
        } finally {
            for (int i = 0; i < keyTypes.size(); i++) projection.set(i, null);
            keyRow.wrap(null);
        }
    }

    private Object wireValue(Type type, Object value, boolean key, RowBudget budget) {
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
            case LIST -> {
                var elementType = type.asListType().elementType();
                var elements = (List<?>) value;
                budget.charge(Math.multiplyExact(Math.multiplyExact(CELL_OVERHEAD,
                        genericCell(elementType).cells), elements.size()));
                var result = new ArrayList<Object>(elements.size());
                for (Object element : elements) result.add(wireGeneric(elementType, element, budget));
                yield result;
            }
            case MAP -> {
                var map = type.asMapType();
                var entries = (Map<?, ?>) value;
                long entryCells = Math.addExact(1L, Math.addExact(genericCell(map.keyType()).cells,
                        genericCell(map.valueType()).cells));
                budget.charge(Math.multiplyExact(Math.multiplyExact(CELL_OVERHEAD, entryCells), entries.size()));
                var result = new ArrayList<List<Object>>(entries.size());
                for (var entry : entries.entrySet()) {
                    result.add(Arrays.asList(wireGeneric(map.keyType(), entry.getKey(), budget),
                            wireGeneric(map.valueType(), entry.getValue(), budget)));
                }
                yield result;
            }
            case STRUCT -> throw new UnsupportedOperationException("Iceberg transformed sort key must be scalar");
            case STRING -> {
                var string = (CharSequence) value;
                budget.charge(4L * string.length());
                yield string.toString();
            }
            case FIXED, BINARY -> {
                var buffer = ((ByteBuffer) value).duplicate();
                budget.charge(buffer.remaining());
                byte[] detached = new byte[buffer.remaining()];
                buffer.get(detached);
                yield detached;
            }
            case UUID -> {
                var uuid = (UUID) value;
                // Iceberg 1.12 compares UUID with Java's signed high and low
                // halves. The sorted wire uses unsigned byte order, so flip
                // each key half's sign bit; the payload stays canonical.
                budget.charge(16);
                long high = uuid.getMostSignificantBits();
                long low = uuid.getLeastSignificantBits();
                yield ByteBuffer.allocate(16).putLong(key ? high ^ Long.MIN_VALUE : high)
                        .putLong(key ? low ^ Long.MIN_VALUE : low).array();
            }
            default -> value;
        };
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
            case LIST -> {
                var elements = (List<?>) value;
                var result = new ArrayList<Object>(elements.size());
                for (Object element : elements) result.add(sdkValue(type.asListType().elementType(), element));
                yield result;
            }
            case MAP -> {
                var map = type.asMapType();
                var entries = (Map<?, ?>) value;
                var result = new LinkedHashMap<Object, Object>();
                var binaryKeys = new java.util.HashSet<ByteBuffer>();
                for (var entry : entries.entrySet()) {
                    Object key = sdkValue(map.keyType(), entry.getKey());
                    if (key == null || result.containsKey(key)
                            || key instanceof byte[] bytes && !binaryKeys.add(ByteBuffer.wrap(bytes))) {
                        throw new IllegalStateException("Iceberg Native output MAP keys must be non-null and unique");
                    }
                    result.put(key, sdkValue(map.valueType(), entry.getValue()));
                }
                yield result;
            }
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
