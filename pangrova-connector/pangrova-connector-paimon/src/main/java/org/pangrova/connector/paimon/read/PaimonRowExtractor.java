package org.pangrova.connector.paimon.read;

import org.apache.paimon.data.DataGetters;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.InternalVector;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.VectorType;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.types.value.ColumnValue;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;

/**
 * Extracts typed values from Paimon InternalRow by ordinal and DataType.
 * Centralizes the type-dispatch logic for row field access.
 */
@Internal
public final class PaimonRowExtractor {

    private static final long NANOS_PER_MILLISECOND = 1_000_000L;
    private static final DataType MULTISET_COUNT_TYPE = new IntType(false);

    private PaimonRowExtractor() {}

    /** Extracts one exact SDK value without coercing its declared precision. */
    public static Object getValue(InternalRow row, int ordinal, DataType type) {
        if (row.isNullAt(ordinal)) {
            return null;
        }
        return extractNonNull(row, ordinal, type);
    }

    /** Detaches a selected SDK field into the existing typed row representation. */
    public static ColumnValue getColumnValue(InternalRow row, int ordinal, DataType type) {
        return typed(row, ordinal, type);
    }

    private static ColumnValue typed(DataGetters values, int ordinal, DataType type) {
        if (values.isNullAt(ordinal)) return new ColumnValue.NullValue();
        return switch (type.getTypeRoot()) {
            case DATE -> new ColumnValue.DateValue(java.time.LocalDate.ofEpochDay(values.getInt(ordinal)));
            case TIME_WITHOUT_TIME_ZONE -> new ColumnValue.TimeValue(
                    java.time.LocalTime.ofNanoOfDay(values.getInt(ordinal) * NANOS_PER_MILLISECOND));
            case ARRAY -> array(values.getArray(ordinal), (ArrayType) type);
            case VECTOR -> vector(values.getVector(ordinal), (VectorType) type);
            case MAP -> {
                var mapType = (MapType) type;
                yield map(values.getMap(ordinal), mapType.getKeyType(), mapType.getValueType());
            }
            // Paimon describes a multiset as element -> integer multiplicity.
            // The canonical connector declaration is MAP(element, INTEGER).
            case MULTISET -> map(values.getMap(ordinal), ((MultisetType) type).getElementType(), MULTISET_COUNT_TYPE);
            case ROW -> {
                var rowType = (RowType) type;
                yield struct(values.getRow(ordinal, rowType.getFieldCount()), rowType);
            }
            default -> ColumnValue.of(extractNonNull(values, ordinal, type));
        };
    }

    private static ColumnValue.ArrayValue array(InternalArray array, ArrayType type) {
        return elements(array, type.getElementType());
    }

    private static ColumnValue.ArrayValue elements(InternalArray array, DataType elementType) {
        var values = new ArrayList<Object>(array.size());
        for (int i = 0; i < array.size(); i++) {
            values.add(raw(array, i, elementType));
        }
        return new ColumnValue.ArrayValue(values);
    }

    private static ColumnValue vector(InternalVector vector, VectorType type) {
        if (vector.size() != type.getLength()) {
            throw new IllegalArgumentException("Paimon vector dimension differs from its declaration");
        }
        for (int i = 0; i < vector.size(); i++) {
            if (vector.isNullAt(i)) {
                throw new IllegalArgumentException("Paimon vector elements cannot be null");
            }
        }
        // SDK vectors use primitive coordinates; the column itself may still be SQL NULL.
        // Preserve the same float/double vs ARRAY mapping as the published column declaration.
        DataType elementType = type.getElementType();
        return switch (elementType.getTypeRoot()) {
            case FLOAT -> new ColumnValue.VectorValue(vector.toFloatArray());
            case DOUBLE -> new ColumnValue.DoubleVectorValue(vector.toDoubleArray());
            case BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT -> elements(vector, elementType);
            default -> throw new IllegalArgumentException("Unsupported Paimon vector element: " + elementType);
        };
    }

    private static ColumnValue.MapValue map(InternalMap map, DataType keyType, DataType valueType) {
        var keys = map.keyArray();
        var values = map.valueArray();
        var entries = new LinkedHashMap<Object, Object>();
        // Match the write side's SQL key identity: binary arrays compare by bytes.
        var binaryKeys = switch (keyType.getTypeRoot()) {
            case BINARY, VARBINARY -> new HashSet<ByteBuffer>(map.size());
            default -> null;
        };
        for (int i = 0; i < map.size(); i++) {
            Object key = raw(keys, i, keyType);
            if (key == null) throw new IllegalArgumentException("Map keys must not be null");
            boolean duplicate = binaryKeys == null ? entries.containsKey(key)
                    : !binaryKeys.add(ByteBuffer.wrap((byte[]) key));
            if (duplicate) {
                throw new IllegalArgumentException("Paimon MAP contains duplicate keys");
            }
            entries.put(key, raw(values, i, valueType));
        }
        return new ColumnValue.MapValue(entries);
    }

    private static ColumnValue.RowValue struct(InternalRow row, RowType type) {
        var fields = type.getFields();
        var values = new ArrayList<Object>(fields.size());
        for (int i = 0; i < fields.size(); i++) {
            values.add(raw(row, i, fields.get(i).type()));
        }
        return new ColumnValue.RowValue(values);
    }

    private static Object raw(DataGetters values, int ordinal, DataType type) {
        return ColumnValue.toRaw(typed(values, ordinal, type));
    }

    /** Canonical non-null TypedRow representation of the exact SDK value. */
    static Class<?> canonicalValueClass(DataType type) {
        return switch (type.getTypeRoot()) {
            case BOOLEAN -> Boolean.class;
            case TINYINT, SMALLINT, INTEGER -> Integer.class;
            case TIME_WITHOUT_TIME_ZONE -> java.time.LocalTime.class;
            case DATE -> java.time.LocalDate.class;
            case BIGINT -> Long.class;
            case FLOAT -> Float.class;
            case DOUBLE -> Double.class;
            case CHAR, VARCHAR -> String.class;
            case DECIMAL -> java.math.BigDecimal.class;
            case TIMESTAMP_WITHOUT_TIME_ZONE, TIMESTAMP_WITH_LOCAL_TIME_ZONE -> java.time.LocalDateTime.class;
            case BINARY, VARBINARY -> byte[].class;
            default -> Object.class;
        };
    }

    private static Object extractNonNull(DataGetters row, int ordinal, DataType type) {
        return switch (type.getTypeRoot()) {
            case BOOLEAN -> row.getBoolean(ordinal);
            case TINYINT -> row.getByte(ordinal);
            case SMALLINT -> row.getShort(ordinal);
            case INTEGER, DATE -> row.getInt(ordinal);
            case BIGINT -> row.getLong(ordinal);
            case FLOAT -> row.getFloat(ordinal);
            case DOUBLE -> row.getDouble(ordinal);
            case CHAR, VARCHAR -> row.getString(ordinal).toString();
            case DECIMAL -> {
                DecimalType dt = (DecimalType) type;
                yield row.getDecimal(ordinal, dt.getPrecision(), dt.getScale()).toBigDecimal();
            }
            // Paimon uses the declared precision to choose compact versus extended binary row layout.
            case TIMESTAMP_WITHOUT_TIME_ZONE ->
                row.getTimestamp(ordinal, ((TimestampType) type).getPrecision()).toLocalDateTime();
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE ->
                row.getTimestamp(ordinal, ((LocalZonedTimestampType) type).getPrecision()).toLocalDateTime();
            case BINARY, VARBINARY -> row.getBinary(ordinal);
            case TIME_WITHOUT_TIME_ZONE -> row.getInt(ordinal);
            default -> throw new IllegalArgumentException("Unsupported Paimon type: " + type.getTypeRoot());
        };
    }
}
